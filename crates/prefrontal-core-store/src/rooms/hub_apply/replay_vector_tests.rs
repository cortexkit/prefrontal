//! A fixed log of records must always give the same events with the same
//! numbers. `test-vectors/room-hub-replay-v1/README.md` says why.

use super::*;
use crate::room_hub::{hub_room_subject, HubRoomDelivery, HubRoomOpen};

#[derive(serde::Deserialize)]
struct Logged {
    hub_seq: u64,
    record: HubRoomRecord,
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct Event {
    room_id: String,
    seq: i64,
    kind: String,
    event_id: String,
    /// `inert` for a refused post, `None` for everything that counts.
    #[serde(default)]
    hub_state: Option<String>,
}

#[test]
fn the_recorded_log_gives_the_recorded_events() {
    let log: Vec<Logged> = serde_json::from_str(include_str!(
        "../../../../../test-vectors/room-hub-replay-v1/log.json"
    ))
    .unwrap();
    let expected: Vec<Event> = serde_json::from_str(include_str!(
        "../../../../../test-vectors/room-hub-replay-v1/events.json"
    ))
    .unwrap();
    let dir = crate::ScratchDir::new("room-hub-replay");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "room-hub-replay",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();

    let mut previous = BTreeMap::new();
    for Logged { hub_seq, record } in log {
        let at = record.created_at;
        let prev = previous
            .insert(record.room_id.clone(), hub_seq)
            .unwrap_or(0);
        let delivery = HubRoomDelivery {
            stream_seq: hub_seq,
            subject: hub_room_subject(&record.room_id).unwrap(),
            wire: Vec::new(),
        };
        let opened = HubRoomOpen::Opened(record.clear(1, prev), Box::new(record));
        let outcome = store.hub_room_intake(&delivery, &opened, at).unwrap();
        assert!(
            matches!(
                outcome,
                HubIntake::Applied | HubIntake::Rejected | HubIntake::Ignored
            ),
            "record {hub_seq}: {outcome:?}"
        );
    }

    let events = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT room_id,seq,kind,event_id,hub_state FROM room_events ORDER BY hub_seq,room_id,seq",
            )?
            .query_map([], |row| {
                Ok(Event {
                    room_id: row.get(0)?,
                    seq: row.get(1)?,
                    kind: row.get(2)?,
                    event_id: row.get(3)?,
                    hub_state: row.get(4)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(events, expected);
}
