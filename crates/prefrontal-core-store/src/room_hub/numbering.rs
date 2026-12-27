//! Shared rooms whose events have other numbers here than on another computer.
//!
//! The hub's order decides an event's number in the room, so every computer
//! counts alike. An event written on one computer only takes a number there and
//! shifts all later ones. Two builds that apply one record by different rules
//! part the numbers, too. Records name their targets by event id, so nothing
//! breaks; this is how somebody learns of it.

use rusqlite::{params, Connection};
use serde::Deserialize;

use crate::{AlfonsoCoreStore, CoreStoreError};

/// Only a room's newest events are read. The hub number is stored behind the
/// event's body, so reading it for a room's whole history would load every post.
/// With 5,000 events the read took 1.2 s on a cold disk. No room gets 1,000
/// events between two self-checks, so a new one is seen all the same.
const NEWEST_EVENTS: i64 = 1_000;

/// The copied history up to the switch to the hub is numbered on its own.
const SHARED_NUMBERING_SQL: &str = "SELECT r.room_id,r.title,s.numbering_json,count(e.seq),
        min(e.seq),min(e.created_at),max(e.created_at)
     FROM rooms r LEFT JOIN room_hub_subject s ON s.room_id=r.room_id
     LEFT JOIN room_events e ON e.room_id=r.room_id AND e.hub_seq IS NULL
        AND e.seq>max(r.hub_history_through_seq,
            (SELECT coalesce(max(n.seq),0) FROM room_events n WHERE n.room_id=r.room_id)-?1)
     WHERE r.hub_mode='hub'
     GROUP BY r.room_id HAVING count(e.seq)>0 OR s.numbering_json IS NOT NULL
     ORDER BY r.room_id";

/// Events of a room that never went through the hub.
#[derive(Debug, PartialEq, Eq)]
pub struct UnnumberedEvents {
    pub count: i64,
    pub first_seq: i64,
    pub first_at_ms: i64,
    pub last_at_ms: i64,
}

/// How far a message's number here is from the number that a shared record
/// gave it: positive when it is higher here.
#[derive(Debug, PartialEq, Eq, Deserialize)]
pub struct NumberDifference {
    /// The hub number of the first record that showed a difference.
    #[serde(rename = "first")]
    pub first_hub_seq: i64,
    /// The hub number of the record that showed the present difference first.
    #[serde(rename = "last")]
    pub last_hub_seq: i64,
    pub difference: i64,
}

/// A shared room that is numbered differently on this computer.
#[derive(Debug, PartialEq, Eq)]
pub struct SharedRoomNumbering {
    pub room_id: String,
    pub title: String,
    pub unnumbered: Option<UnnumberedEvents>,
    pub difference: Option<NumberDifference>,
}

/// Remember the difference. Nothing is written while it stays the same.
pub(crate) fn note(
    tx: &Connection,
    room_id: &str,
    hub_seq: u64,
    difference: i64,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "UPDATE room_hub_subject SET numbering_json=json_object(
            'first',coalesce(json_extract(numbering_json,'$.first'),?2),'last',?2,'difference',?3)
         WHERE room_id=?1 AND json_extract(numbering_json,'$.difference') IS NOT ?3",
    )?
    .execute(params![room_id, crate::sql_int::bind(hub_seq)?, difference])?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn shared_rooms_numbered_differently(
        &self,
    ) -> Result<Vec<SharedRoomNumbering>, CoreStoreError> {
        self.shared_numbering_among_newest(NEWEST_EVENTS)
    }

    fn shared_numbering_among_newest(
        &self,
        newest: i64,
    ) -> Result<Vec<SharedRoomNumbering>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(SHARED_NUMBERING_SQL)?
                .query_map([newest], |row| {
                    let difference: Option<NumberDifference> = row
                        .get::<_, Option<String>>(2)?
                        .map(|json| {
                            serde_json::from_str(&json).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    2,
                                    rusqlite::types::Type::Text,
                                    Box::new(error),
                                )
                            })
                        })
                        .transpose()?;
                    let unnumbered = match row.get(3)? {
                        0 => None,
                        count => Some(UnnumberedEvents {
                            count,
                            first_seq: row.get(4)?,
                            first_at_ms: row.get(5)?,
                            last_at_ms: row.get(6)?,
                        }),
                    };
                    Ok(SharedRoomNumbering {
                        room_id: row.get(0)?,
                        title: row.get(1)?,
                        unnumbered,
                        difference,
                    })
                })?
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shared_room_reports_events_past_the_hub_and_a_noted_difference() {
        let dir = crate::ScratchDir::new("hub-numbering");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "hub-numbering",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|c| {
                c.execute_batch(
                    "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                        min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                        max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,
                        hub_mode,hub_history_through_seq)
                     SELECT column1,'channel','Title of '||column1,'pi','chair','active',1,0,0,0,0,7200000,
                        'start_without',1,1,1,column2,column3
                     FROM (VALUES('drifted','hub',2),('counted','hub',0),('private','local',0));
                     INSERT INTO room_hub_subject(room_id,subject)
                     VALUES('drifted','subject-1'),('counted','subject-2'),('private','subject-3');
                     -- Events 1 and 2 are history from before the switch; 4 and 6 passed the hub by.
                     INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,hub_seq)
                     VALUES('drifted',1,'post','system','{}',10,NULL),('drifted',2,'post','system','{}',20,NULL),
                           ('drifted',3,'post','system','{}',30,7),('drifted',4,'post','system','{}',40,NULL),
                           ('drifted',5,'post','system','{}',50,8),('drifted',6,'post','system','{}',60,NULL),
                           ('drifted',7,'post','system','{}',70,9),
                           ('counted',1,'post','system','{}',10,5),
                           ('private',1,'post','system','{}',10,NULL);",
                )
            })
            .unwrap();
        let drifted = |count, first_seq, first_at_ms| SharedRoomNumbering {
            room_id: "drifted".into(),
            title: "Title of drifted".into(),
            unnumbered: Some(UnnumberedEvents {
                count,
                first_seq,
                first_at_ms,
                last_at_ms: 60,
            }),
            difference: None,
        };
        assert_eq!(
            store.shared_rooms_numbered_differently().unwrap(),
            [drifted(2, 4, 40)]
        );
        // Only the newest events are read, by their key.
        assert_eq!(
            store.shared_numbering_among_newest(3).unwrap(),
            [drifted(1, 6, 60)]
        );
        let plan = store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {SHARED_NUMBERING_SQL}"))?
                    .query_map([NEWEST_EVENTS], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH e ") && step.contains("seq>?")),
            "{plan:?}"
        );

        for (hub_seq, difference, noted) in
            [(11, -1, (11, 11)), (12, -1, (11, 11)), (13, 2, (11, 13))]
        {
            store
                .with_conn(|c| note(c, "counted", hub_seq, difference))
                .unwrap();
            assert_eq!(
                store.shared_rooms_numbered_differently().unwrap()[0],
                SharedRoomNumbering {
                    room_id: "counted".into(),
                    title: "Title of counted".into(),
                    unnumbered: None,
                    difference: Some(NumberDifference {
                        first_hub_seq: noted.0,
                        last_hub_seq: noted.1,
                        difference,
                    }),
                }
            );
        }
    }
}
