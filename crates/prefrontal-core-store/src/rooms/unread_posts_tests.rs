use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomStore};

use super::*;

const ROOM: &str = "rm_unread_index";
const BODY_BYTES: usize = 3_100;

fn migrated_store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("room-unread-index");
    let desc = crate::dev_descriptor("room-unread-index", dir.join("store.db").to_string_lossy());
    crate::open_migrated_for_tests(&desc)
        .unwrap()
        .with_test_scratch(dir)
}

/// `count` posts of about `BODY_BYTES` each above the room's head, so each
/// post's row fills most of a page, exercising pagination on long posts.
fn posts(store: &AlfonsoCoreStore, count: i64, author: &RoomIdentity, hub_state: Option<&str>) {
    let pad = "x".repeat(BODY_BYTES);
    store
        .with_conn(|c| {
            c.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?2)
                 INSERT INTO room_events(room_id, seq, kind, author_kind, author_harness,
                     author_session_id, body_json, created_at, hub_state)
                 SELECT ?1, base.head + n.i, 'post', 'member', ?3, ?4,
                        json_object('text', 'post ' || n.i || ' ' || ?5), 2000 + n.i, ?6
                   FROM n, (SELECT COALESCE(MAX(seq), 0) AS head FROM room_events WHERE room_id = ?1) base",
                params![ROOM, count, author.harness, author.session_id, pad, hub_state],
            )
        })
        .unwrap();
}

/// The person's unread count for the room from read position 0, and the pages
/// it read with an empty page cache, as a read after any commit has.
fn cold_count(store: &AlfonsoCoreStore) -> (i64, i64) {
    store
        .with_read(|conn| {
            // A statement first, so the connection holds the current schema.
            conn.query_row("SELECT COUNT(*) FROM rooms", [], |row| row.get::<_, i64>(0))?;
            let unread = UnreadPosts::on(conn)?;
            conn.execute_batch("PRAGMA shrink_memory")?;
            let (mut misses, mut high) = (0, 0);
            let mut status = |reset| {
                // The connection is borrowed for this closure; SQLite owns the live handle.
                unsafe {
                    rusqlite::ffi::sqlite3_db_status(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                        &mut misses,
                        &mut high,
                        reset,
                    )
                }
            };
            assert_eq!(status(1), rusqlite::ffi::SQLITE_OK);
            let count = unread.count(conn, ROOM, 0)?;
            assert_eq!(status(0), rusqlite::ffi::SQLITE_OK);
            Ok((count, i64::from(misses)))
        })
        .unwrap()
}

/// Without the index the count reads each unread post's row for its late
/// `hub_state` column, about a page a post. Once the background build has
/// made the index, the same count reads a few index pages, and it still
/// leaves out the person's own posts and posts mirrored from the hub.
#[test]
fn the_unread_count_reads_index_pages_once_the_index_is_built() {
    let store = migrated_store();
    let mut input = CreateRoomInput::meeting("unread index", vec![]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.now = Some(1_000);
    store
        .create_room(&RoomIdentity::new("opencode", "owner"), &input)
        .unwrap();
    posts(&store, 120, &RoomIdentity::new("opencode", "author"), None);
    posts(&store, 10, &operator_identity(), None);
    posts(
        &store,
        10,
        &RoomIdentity::new("opencode", "author"),
        Some("pending"),
    );

    let (count, pages) = cold_count(&store);
    assert_eq!(count, 120);
    assert!(
        pages >= 120,
        "the old query reads each post's row: {pages} pages"
    );

    assert!(!store.prepare_room_unread_index().unwrap().is_zero());
    assert!(
        store.prepare_room_unread_index().unwrap().is_zero(),
        "a built index is not built again"
    );
    let (count, pages) = cold_count(&store);
    assert_eq!(count, 120);
    assert!(
        pages <= 6,
        "the indexed count reads index pages alone: {pages} pages"
    );
}
