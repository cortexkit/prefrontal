//! Two computers share a room, and the first holds one event more.

use super::*;
use crate::room_hub::{
    hub_room_subject, HubRoomDelivery, HubRoomOpen, HubWriteState, NumberDifference,
    RoomPostAdmission,
};

const ROOM: &str = "rm_numbers";
const NOW: i64 = 1_800_000_000_000;

struct Computer {
    _dir: crate::ScratchDir,
    store: AlfonsoCoreStore,
}

struct Pair {
    first: Computer,
    second: Computer,
    hub_seq: u64,
}

fn host() -> RoomIdentity {
    RoomIdentity::new("opencode", "host")
}

fn computer(label: &str, box_id: &str) -> Computer {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.adopt_daemon_machine_id(box_id, 1).unwrap();
    store.set_room_hub_unavailable(None);
    Computer { _dir: dir, store }
}

impl Computer {
    fn post(&self, text: &str, reply_to_seq: Option<i64>, now: i64) -> RoomPostAdmission {
        let input = RoomPostInput {
            text: text.into(),
            reply_to_seq,
            lease_generation: None,
            send_id: Some(format!("send-{text}")),
            now: Some(now),
        };
        self.store
            .admit_room_post(ROOM, &host(), &input, false, None, &[])
            .unwrap()
    }

    fn react(&self, seq: i64, now: i64) {
        let input = RoomSignalInput {
            kind: SignalKind::Ack,
            seq: Some(seq),
            note: None,
            send_id: None,
            now: None,
        };
        self.store
            .admit_room_state(ROOM, HubRoomCommand::signal(&host(), &input, None), now)
            .unwrap()
            .unwrap();
    }

    /// The kind and body of an event that counts in the room.
    fn event(&self, seq: i64) -> Option<(String, Value)> {
        self.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT kind,body_json FROM room_events
                     WHERE room_id=?1 AND seq=?2 AND hub_state IS NULL",
                    params![ROOM, seq],
                    |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
                )
                .optional()
            })
            .unwrap()
            .map(|(kind, body)| (kind, serde_json::from_str(&body).unwrap()))
    }

    fn read_through(&self) -> i64 {
        self.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT coalesce(max(read_seq),0) FROM room_operator_read_position
                     WHERE room_id=?1",
                    [ROOM],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    fn difference(&self) -> Option<NumberDifference> {
        self.store
            .shared_rooms_numbered_differently()
            .unwrap()
            .pop()
            .and_then(|room| room.difference)
    }
}

impl Pair {
    /// The room has event 1 (enter) on both. The first computer then holds an
    /// event of its own as 2, so the shared post is 3 there and 2 on the second.
    fn new(label: &str) -> Self {
        let mut pair = Self {
            first: computer(
                &format!("{label}-first"),
                "00000000000000000000000000000001",
            ),
            second: computer(
                &format!("{label}-second"),
                "00000000000000000000000000000002",
            ),
            hub_seq: 0,
        };
        let mut create = CreateRoomInput::meeting("Numbers", vec![]);
        create.room_id = Some(ROOM.into());
        create.mode = RoomKind::Channel;
        create.now = Some(NOW);
        pair.first
            .store
            .admit_room_create(&host(), &create)
            .unwrap();
        pair.publish_first(|_| {});
        pair.first
            .store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,
                        event_id,author_agent_id)
                     VALUES(?1,2,'post','system','{\"text\":\"Only here\"}',?2,'only-here','')",
                    params![ROOM, NOW],
                )
            })
            .unwrap();
        pair.second.post("Shared", None, NOW + 1_000);
        while let Some(entry) = pair.second.store.hub_room_outbox_head(NOW).unwrap() {
            pair.second
                .store
                .hub_room_stamp(&entry, pair.hub_seq + 1, NOW)
                .unwrap();
            pair.deliver(entry.record);
        }
        assert_eq!(pair.first.event(3).unwrap().1["text"], "Shared");
        assert_eq!(pair.second.event(2).unwrap().1["text"], "Shared");
        pair
    }

    /// Both computers take what the first one wrote.
    fn publish_first(&mut self, alter: fn(&mut HubRoomRecord)) {
        while let Some(entry) = self.first.store.hub_room_outbox_head(NOW).unwrap() {
            self.first
                .store
                .hub_room_stamp(&entry, self.hub_seq + 1, NOW)
                .unwrap();
            let mut record = entry.record;
            alter(&mut record);
            self.deliver(record);
        }
    }

    fn deliver(&mut self, record: HubRoomRecord) {
        let previous = self.hub_seq;
        self.hub_seq += 1;
        let delivery = HubRoomDelivery {
            stream_seq: self.hub_seq,
            subject: hub_room_subject(ROOM).unwrap(),
            wire: Vec::new(),
        };
        let opened = HubRoomOpen::Opened(record.clear(1, previous), Box::new(record));
        for computer in [&self.first, &self.second] {
            assert_eq!(
                computer
                    .store
                    .hub_room_intake(&delivery, &opened, NOW)
                    .unwrap(),
                HubIntake::Applied
            );
        }
    }
}

fn targets(computer: &Computer, reply: i64) -> (Value, Value) {
    let (kind, post) = computer.event(reply).unwrap();
    assert_eq!(kind, "post");
    let (kind, reaction) = computer.event(reply + 1).unwrap();
    assert_eq!(kind, "signal");
    (post["replyToSeq"].clone(), reaction["targetSeq"].clone())
}

#[test]
fn a_reply_a_reaction_and_a_read_mark_find_their_message_under_its_number_here() {
    let mut pair = Pair::new("numbers-found");
    pair.first.post("Reply", Some(3), NOW + 2_000);
    pair.first.react(3, NOW + 3_000);
    pair.first.store.mark_room_read(ROOM, 3).unwrap();
    pair.publish_first(|_| {});

    assert_eq!(targets(&pair.first, 4), (json!(3), json!(3)));
    assert_eq!(targets(&pair.second, 3), (json!(2), json!(2)));
    assert_eq!(pair.first.read_through(), 3);
    assert_eq!(pair.second.read_through(), 2);

    // The records came from the first computer, so only the second differs.
    assert_eq!(pair.first.difference(), None);
    assert_eq!(
        pair.second.difference(),
        Some(NumberDifference {
            first_hub_seq: 3,
            last_hub_seq: 3,
            difference: -1,
        })
    );

    // A repeat names the number of the computer where the post was written.
    let RoomPostAdmission::Echoed(repeat) = pair.second.post("Reply", Some(3), NOW + 4_000) else {
        panic!("the repeated send must be recognised")
    };
    assert_eq!(repeat.state, HubWriteState::Committed);
}

#[test]
fn a_target_this_computer_lacks_is_never_replaced_by_the_message_with_its_number() {
    let mut pair = Pair::new("numbers-unknown");
    pair.first.store.mark_room_read(ROOM, 2).unwrap();
    pair.first.post("Reply", Some(2), NOW + 2_000);
    pair.first.react(2, NOW + 3_000);
    pair.publish_first(|_| {});

    assert_eq!(targets(&pair.first, 4), (json!(2), json!(2)));
    let (kind, reply) = pair.second.event(3).unwrap();
    assert_eq!((kind.as_str(), &reply["text"]), ("post", &json!("Reply")));
    assert_eq!(reply["replyToSeq"], Value::Null);
    assert_eq!(pair.second.event(4), None);
    assert_eq!(pair.second.read_through(), 0);
}

#[test]
fn a_record_of_an_older_build_is_applied_by_its_number() {
    let mut pair = Pair::new("numbers-older");
    pair.first.store.mark_room_read(ROOM, 2).unwrap();
    pair.first.post("Reply", Some(2), NOW + 2_000);
    pair.first.react(2, NOW + 3_000);
    pair.publish_first(|record| match &mut record.payload {
        HubRoomPayload::Post { reply_event_id, .. } => *reply_event_id = None,
        HubRoomPayload::Read { event_id, .. } => *event_id = None,
        HubRoomPayload::State { command } => {
            if let HubRoomCommand::Signal { event_id, .. } = command.as_mut() {
                *event_id = None;
            }
        }
        HubRoomPayload::History { .. } => {}
    });

    assert_eq!(targets(&pair.second, 3), (json!(2), json!(2)));
    assert_eq!(pair.second.read_through(), 2);
    assert_eq!(pair.second.difference(), None);
}

/// An older build's mark says 3, and the message with that number here isn't the
/// one that the person read.
#[test]
fn a_read_mark_with_only_a_number_moves_nothing_where_the_numbers_are_known_to_differ() {
    for noted in [false, true] {
        let mut pair = Pair::new("numbers-older-read");
        if noted {
            // A record with an event id shows the difference, and the message
            // with the number 3 is there when the mark arrives.
            pair.first.react(3, NOW + 2_000);
            pair.publish_first(|_| {});
            assert!(pair.second.difference().is_some());
        }
        pair.first.store.mark_room_read(ROOM, 3).unwrap();
        pair.publish_first(|record| {
            if let HubRoomPayload::Read { event_id, .. } = &mut record.payload {
                *event_id = None;
            }
        });
        assert_eq!(pair.first.read_through(), 3);
        assert_eq!(pair.second.read_through(), 0, "noted: {noted}");
    }
}

/// A build without event ids queued the records before the update.
#[test]
fn a_queued_record_gets_the_event_id_of_its_target_before_it_is_sent() {
    let strip = "UPDATE bus_outbox SET payload_json=json_remove(payload_json,
        '$.payload.event_id','$.payload.reply_event_id','$.payload.command.event_id')
        WHERE family='hub_room' AND published_at IS NULL";
    let mut pair = Pair::new("numbers-queued");
    pair.first.post("Reply", Some(3), NOW + 2_000);
    pair.first.react(3, NOW + 3_000);
    pair.first.store.mark_room_read(ROOM, 3).unwrap();
    pair.first
        .store
        .with_conn(|conn| {
            assert_eq!(conn.execute(strip, [])?, 3);
            Ok(())
        })
        .unwrap();
    pair.publish_first(|_| {});
    assert_eq!(targets(&pair.second, 3), (json!(2), json!(2)));
    assert_eq!(pair.second.read_through(), 2);

    // After a rebuild the number can name another event than the record meant.
    pair.first.store.mark_room_read(ROOM, 4).unwrap();
    pair.first
        .store
        .with_conn(|conn| {
            conn.execute(strip, [])?;
            conn.execute(
                "INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active)
                 VALUES(?1,'Numbers','',1,0)",
                [ROOM],
            )
        })
        .unwrap();
    let entry = pair.first.store.hub_room_outbox_head(NOW).unwrap().unwrap();
    assert!(matches!(
        entry.record.payload,
        HubRoomPayload::Read {
            n: 4,
            event_id: None
        }
    ));
}

#[test]
fn a_reply_loads_its_parent_under_the_number_here() {
    let mut pair = Pair::new("numbers-history");
    pair.first.post("Newer", None, NOW + 2_000);
    pair.publish_first(|_| {});
    let parent = pair
        .second
        .store
        .with_read(|conn| target::event_id(conn, ROOM, Some(2)))
        .unwrap();
    let record = HubRoomRecord {
        event_id: "reply".into(),
        room_id: ROOM.into(),
        origin_box: "00000000000000000000000000000001".into(),
        created_at: NOW + 3_000,
        payload: HubRoomPayload::Post {
            author: host(),
            author_agent_id: None,
            input: RoomPostInput {
                text: "Reply".into(),
                reply_to_seq: Some(3),
                lease_generation: None,
                send_id: None,
                now: None,
            },
            operator: None,
            urgent: false,
            deliver: None,
            lane: None,
            verified: vec![],
            via_flow: None,
            reply_event_id: parent,
            writer_sends_alerts: true,
        },
        reseed: None,
    };
    let prepared = pair
        .second
        .store
        .with_read(|conn| PreparedHubPost::read(conn, &record))
        .unwrap()
        .unwrap();
    let loaded: Vec<_> = prepared
        .history
        .unwrap()
        .events
        .iter()
        .map(|event| event.seq)
        .collect();
    // The author's newest post is 3, so 2 is there only as the reply's parent.
    assert_eq!(loaded, [1, 2, 3]);
}
