//! Raw store reads and writes the shared-rooms test fixtures need, kept here
//! because only this crate runs SQL.

use std::path::Path;

/// The highest hub sequence the store has received for `room_id`, or 0.
pub fn received_through(path: &Path, room_id: &str) -> u64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT coalesce((SELECT received_through FROM room_hub_subject WHERE room_id=?1),0)",
            [room_id],
            |row| Ok(u64::try_from(row.get::<_, i64>(0)?).unwrap()),
        )
        .unwrap()
}

/// Posts are numbered from the clock. This starts the numbers at a fixed one that no clock
/// reaches, so that recorded samples and compared texts stay the same.
pub fn fix_post_numbers(store: &crate::AlfonsoCoreStore) {
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE room_hub_store SET live_counter=max(live_counter,9000000000000)",
                [],
            )
        })
        .unwrap();
}

/// Turns a hub room back into a local one that stays local. Returns the number
/// of rooms changed.
pub fn keep_room_local(path: &Path, room_id: &str) -> usize {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE rooms SET hub_mode='local',hub_kept_local=1 WHERE room_id=?1 AND hub_mode='hub'",
            [room_id],
        )
        .unwrap()
}
