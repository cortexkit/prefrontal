use super::*;

fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map([1_000_000_i64], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

/// Wake resolution lists rooms after every room commit. Both recipient
/// branches must read only their partial index: no fetch of each recipient's
/// table row to find its room.
#[test]
fn unresolved_wake_rooms_read_recipients_from_covering_indexes() {
    let dir = crate::ScratchDir::new("hub-wake-rooms-plan");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "hub-wake-rooms-plan",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let details = store
        .with_read(|c| Ok(plan(c, UNRESOLVED_WAKE_ROOMS_SQL)))
        .unwrap();
    for index in ["room_hub_recipient_unknown", "room_hub_recipient_pending"] {
        assert!(
            details
                .iter()
                .any(|detail| detail.contains(&format!("COVERING INDEX {index}"))),
            "expected a covering read of {index}, got {details:?}"
        );
    }
    assert!(
        details
            .iter()
            .all(|detail| !detail.contains("SCAN p") || detail.contains("COVERING INDEX")),
        "a recipient branch reads table rows: {details:?}"
    );
}
