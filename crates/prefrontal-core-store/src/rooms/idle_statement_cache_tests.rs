use super::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
#[test]
fn board_projection_statements_are_prepared_once_per_connection() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE board_live_blocks(room_id TEXT, block_id TEXT, lane TEXT, body_json TEXT, last_event_seq INTEGER, last_event_at_ms INTEGER, retired INTEGER)").unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reads);
    conn.authorizer(Some(move |ctx: AuthContext<'_>| {
        if matches!(
            ctx.action,
            AuthAction::Read {
                table_name: "board_live_blocks",
                ..
            }
        ) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        Authorization::Allow
    }))
    .unwrap();
    let pass = || {
        load_board_live_blocks(&conn, "board").unwrap();
        load_board_live_lane_blocks(&conn, "board", false).unwrap();
    };
    pass();
    let first = reads.swap(0, Ordering::Relaxed);
    for _ in 0..10 {
        pass();
    }
    let repeated = reads.load(Ordering::Relaxed);
    println!("board statement compile reads: first={first}, ten repeated passes={repeated}");
    assert!(
        first > 0,
        "authorizer must observe real statement compilation"
    );
    assert_eq!(repeated, 0, "board projection queries were prepared again");
}
