use super::*;
use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomPostInput, RoomStore};
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

mod post_profile;

type AfterRead = Box<dyn FnOnce(&AlfonsoCoreStore)>;

thread_local! {
    static AFTER_POST_READ: RefCell<Option<AfterRead>> = RefCell::new(None);
}

pub(super) fn after_post_read(store: &AlfonsoCoreStore) {
    if let Some(callback) = AFTER_POST_READ.with(|hook| hook.borrow_mut().take()) {
        callback(store);
    }
}

const BOX_ID: &str = "00000000000000000000000000000001";

fn fixture(label: &str, room_count: usize) -> (crate::ScratchDir, AlfonsoCoreStore, RoomIdentity) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let owner = RoomIdentity::new("opencode", "channel-owner");
    for i in 0..room_count {
        let mut input = CreateRoomInput::meeting("channel", vec![]);
        input.room_id = Some(room_id(i));
        input.mode = RoomKind::Channel;
        input.now = Some(1_000);
        store.create_room(&owner, &input).unwrap();
    }
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        tx.execute("UPDATE room_hub_store SET box_id=?1", [BOX_ID])?;
        tx.execute("UPDATE rooms SET hub_mode='hub',hub_origin_box=?1", [BOX_ID])?;
        tx.execute(
            "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
             SELECT room_id,MAX(seq)+1,'enter','member','opencode','channel-owner','{}',1000
             FROM room_events GROUP BY room_id",
            [],
        )?;
        tx.commit()
    }).unwrap();
    (dir, store, owner)
}

fn room_id(i: usize) -> String {
    format!("rm_channel_{i}")
}

fn message(
    room: &str,
    seq: u64,
    previous: u64,
    payload: HubRoomPayload,
) -> (HubRoomDelivery, HubRoomOpen) {
    let record = HubRoomRecord {
        event_id: format!("event-{seq}"),
        room_id: room.into(),
        origin_box: BOX_ID.into(),
        created_at: 20_000,
        payload,
        reseed: None,
    };
    (
        HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(room).unwrap(),
            wire: Vec::new(),
        },
        HubRoomOpen::Opened(record.clear(1, previous), Box::new(record)),
    )
}

fn post(author: RoomIdentity, reply_to_seq: Option<i64>) -> HubRoomPayload {
    HubRoomPayload::Post {
        author,
        author_agent_id: None,
        input: RoomPostInput {
            text: "hello @User".into(),
            reply_to_seq,
            lease_generation: None,
            send_id: None,
            now: None,
        },
        operator: None,
        urgent: false,
        deliver: None,
        lane: None,
        verified: Vec::new(),
        via_flow: None,
        reply_event_id: None,
        writer_sends_alerts: true,
    }
}

#[test]
fn a_store_from_a_backup_never_gives_a_new_post_the_id_of_an_earlier_one() {
    let (_dir, store, owner) = fixture("restored-post-counter", 1);
    let room = room_id(0);
    let id =
        |counter: i64| crate::room_hub::hub_room_event_id(&room, BOX_ID, "l", &counter.to_string());
    let reserve = |at| {
        store
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                let payload = post(owner.clone(), None);
                let id = crate::room_hub::pending::reserve(&tx, &room, BOX_ID, at, payload, false)?;
                tx.commit()?;
                Ok(id)
            })
            .unwrap()
    };
    // Whatever number the backup holds, the clock is past those given out since.
    assert_eq!(reserve(1_000), id(1_000));
    assert_eq!(reserve(1_000), id(1_001));

    // A post from the lost hours comes back from the hub.
    let (delivery, opened) = message(&room, 1, 0, post(owner.clone(), None));
    let HubRoomOpen::Opened(_, mut record) = opened else {
        unreachable!()
    };
    record.event_id = id(5_000);
    let opened = HubRoomOpen::Opened(record.clear(1, 0), record);
    store.hub_room_intake(&delivery, &opened, 2_000).unwrap();
    assert_eq!(reserve(2_000), id(5_001));

    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO room_hub_receipt(room_id,event_id,hub_seq,outcome) VALUES(?1,?2,2,'applied')",
                params![room, id(5_002)],
            )
        })
        .unwrap();
    assert_eq!(reserve(2_000), id(5_003));
}

#[test]
fn colliding_shared_create_leaves_a_reportable_rejection() {
    use crate::room_hub::HubWriteState;
    use crate::{operator_identity, OperatorRoomCaller, OperatorRoomMutationAction};

    let (_dir, store, _) = fixture("hub-create-collision", 0);
    let chair = operator_identity();
    let device = OperatorRoomCaller {
        display_name: "User".into(),
        device: RoomIdentity::new("ck-app", "phone"),
    };
    store.adopt_daemon_machine_id(BOX_ID, 1).unwrap();
    store.set_room_hub_unavailable(None);
    let mut input = CreateRoomInput::meeting("colliding channel", vec![]);
    input.room_id = Some("rm_colliding_channel".into());
    input.mode = RoomKind::Channel;
    let create = || {
        store
            .mutate_operator_room(
                OperatorRoomMutationAction::Create(&input),
                Some("create-send"),
                &device,
            )
            .unwrap()
    };
    let reply = create();
    assert_eq!(reply["reply"]["state"], "sending");
    let now = crate::now_ms();
    let entry = store.hub_room_outbox_head(now).unwrap().unwrap();
    let room = entry.record.room_id.as_str();
    let pending = || store.list_rooms_for_app(None, &chair, true).unwrap().1;
    let rows = pending();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, HubWriteState::Sending);

    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_create_rejection BEFORE UPDATE OF rejected ON room_hub_pending
                 WHEN NEW.rejected = 1 BEGIN SELECT RAISE(ABORT, 'rejection write failed'); END;",
            )
        })
        .unwrap();
    assert!(store.hub_room_mark_collision(&entry, now).is_err());
    assert_eq!(
        store.hub_room_outbox_head(now).unwrap().unwrap().outbox_seq,
        entry.outbox_seq,
        "quarantine must roll back with the pending rejection"
    );
    assert_eq!(pending()[0].state, HubWriteState::Sending);
    store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_create_rejection"))
        .unwrap();

    store.hub_room_mark_collision(&entry, now).unwrap();
    assert!(store.hub_room_outbox_head(now).unwrap().is_none());
    assert!(store.hub_room_repair(room, now).is_err());
    let rows = pending();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, HubWriteState::Rejected);
    assert_eq!(rows[0].send_id.as_deref(), Some("create-send"));
    assert_eq!(rows[0].reason.as_deref(), Some("collided"));
    assert!(store
        .dismiss_operator_room_rejection(room, "create-send")
        .unwrap());
    assert!(pending().is_empty());
    assert_eq!(create()["reply"]["state"], "rejected");
}

/// A delivery from another computer, which owns the room's history. Each is
/// written a minute after the previous one, past the channel post rate limit.
fn foreign_message(
    room: &str,
    seq: u64,
    previous: u64,
    payload: HubRoomPayload,
) -> (HubRoomDelivery, HubRoomOpen) {
    let record = HubRoomRecord {
        event_id: format!("foreign-event-{seq}"),
        room_id: room.into(),
        origin_box: "00000000000000000000000000000002".into(),
        created_at: 20_000 + seq as i64 * 60_000,
        payload,
        reseed: None,
    };
    (
        HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(room).unwrap(),
            wire: Vec::new(),
        },
        HubRoomOpen::Opened(record.clear(1, previous), Box::new(record)),
    )
}

fn winner_create(room: &str, chair: &RoomIdentity) -> HubRoomPayload {
    use crate::room_hub::HubRoomCommand;
    let mut input = CreateRoomInput::meeting("their channel", vec![]);
    input.room_id = Some(room.into());
    input.mode = RoomKind::Channel;
    input.now = Some(1_000);
    HubRoomPayload::State {
        command: Box::new(HubRoomCommand::Create {
            chair: chair.clone(),
            input,
            operator: None,
        }),
    }
}

/// The other computer's create of `room` and two of its posts, as the fleet
/// stream delivers them at stream positions 1 to 3.
fn winner_deliveries(room: &str) -> Vec<(HubRoomDelivery, HubRoomOpen)> {
    let winner = RoomIdentity::new("opencode", "other-computer-chair");
    let mut deliveries = vec![foreign_message(room, 1, 0, winner_create(room, &winner))];
    for seq in 2..=3 {
        let mut payload = post(winner.clone(), None);
        if let HubRoomPayload::Post { input, .. } = &mut payload {
            input.text = format!("winner post {seq}");
        }
        deliveries.push(foreign_message(room, seq, seq - 1, payload));
    }
    deliveries
}

/// Admit the person's create of `room`, then take the publisher's branch for a
/// subject another computer claimed first.
fn lose_create_claim(store: &AlfonsoCoreStore, room: &str, now: i64) {
    use crate::{OperatorRoomCaller, OperatorRoomMutationAction};
    let device = OperatorRoomCaller {
        display_name: "User".into(),
        device: RoomIdentity::new("ck-app", "phone"),
    };
    store.adopt_daemon_machine_id(BOX_ID, 1).unwrap();
    store.set_room_hub_unavailable(None);
    let mut input = CreateRoomInput::meeting("colliding channel", vec![]);
    input.room_id = Some(room.into());
    input.mode = RoomKind::Channel;
    store
        .mutate_operator_room(
            OperatorRoomMutationAction::Create(&input),
            Some("create-send"),
            &device,
        )
        .unwrap();
    let entry = store.hub_room_outbox_head(now).unwrap().unwrap();
    assert_eq!(entry.record.room_id, room);
    store.hub_room_mark_collision(&entry, now).unwrap();
}

fn queued_for(store: &AlfonsoCoreStore, room: &str) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM room_hub_queue WHERE room_id=?1",
                [room],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn posts_in(store: &AlfonsoCoreStore, room: &str) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM room_events WHERE room_id=?1 AND kind='post'",
                [room],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn subject_fault(store: &AlfonsoCoreStore, room: &str) -> Option<String> {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT fault FROM room_hub_subject WHERE room_id=?1",
                [room],
                |row| row.get(0),
            )
            .optional()
        })
        .unwrap()
        .flatten()
}

#[test]
fn losing_create_claim_still_receives_the_winning_room() {
    use crate::operator_identity;
    use crate::room_hub::HubWriteState;

    let (_dir, store, _) = fixture("hub-create-collision-winner", 0);
    let room = "rm_colliding_channel";
    let now = crate::now_ms();
    lose_create_claim(&store, room, now);
    assert_eq!(subject_fault(&store, room), None);

    // Every other computer applies the winner's create and posts as a copy
    // of that room; this one must too.
    let outcomes: Vec<HubIntake> = winner_deliveries(room)
        .iter()
        .map(|(delivery, opened)| store.hub_room_intake(delivery, opened, now + 1).unwrap())
        .collect();
    let queued = queued_for(&store, room);
    let repair = store
        .hub_room_repair(room, now + 2)
        .err()
        .map(|error| error.code);
    assert!(
        store.get_room(room).unwrap().is_some(),
        "the winning room never appears on this computer: intake returned {outcomes:?}, \
         {queued} of its deliveries wait in room_hub_queue with nothing to drain them, and \
         repair answers {repair:?}"
    );
    assert_eq!(outcomes, [HubIntake::Applied; 3]);
    assert_eq!(queued, 0, "no delivery for the room should stay queued");
    assert_eq!(posts_in(&store, room), 2);

    // The person's own create stays rejected and can still be dismissed.
    let pending = store
        .list_rooms_for_app(None, &operator_identity(), true)
        .unwrap()
        .1;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].state, HubWriteState::Rejected);
    assert_eq!(pending[0].reason.as_deref(), Some("collided"));
    assert!(store
        .dismiss_operator_room_rejection(room, "create-send")
        .unwrap());
}

#[test]
fn deliveries_on_a_collided_subject_are_not_kept() {
    let (_dir, store, owner) = fixture("hub-collided-intake", 1);
    let room = room_id(0);
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            mark_fault(&tx, &room, "collided", 10_000)?;
            tx.commit()
        })
        .unwrap();
    let (delivery, opened) = message(&room, 7, 0, post(owner, None));
    assert_eq!(
        store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
        HubIntake::Ignored
    );
    assert_eq!(queued_for(&store, &room), 0);
    assert_eq!(store.hub_room_checkpoint().unwrap(), 7);
}

#[test]
fn queue_head_discovery_steps_follow_queued_rooms_not_tail_rows() {
    let (_dir, store, _) = fixture("hub-queue-head-work", 0);
    // Measure the actual discovery query on the connection with the progress
    // handler installed, not the queries that seed or apply deliveries.
    store
        .legacy_reads_for_measurement
        .store(true, Ordering::Relaxed);
    let count_steps = |expected: &[u64]| {
        let steps = Arc::new(AtomicUsize::new(0));
        store
            .with_conn_mut(|conn| {
                let steps = steps.clone();
                conn.progress_handler(
                    1,
                    Some(move || {
                        steps.fetch_add(1, Ordering::Relaxed);
                        false
                    }),
                )
            })
            .unwrap();
        let heads = store.hub_room_queue_heads();
        store
            .with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>))
            .unwrap();
        let sequences: Vec<_> = heads
            .unwrap()
            .iter()
            .map(|head| head.delivery.stream_seq)
            .collect();
        assert_eq!(sequences, expected);
        steps.load(Ordering::Relaxed)
    };
    let seed = |sql| store.with_conn(|conn| conn.execute_batch(sql)).unwrap();

    let empty = count_steps(&[]);
    seed(
        "INSERT INTO room_hub_subject(room_id,subject,fault) VALUES
          ('r','subject-r',NULL), ('s','subject-s',NULL), ('faulted','subject-faulted','gapped');
          WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2000)
          INSERT INTO room_hub_subject(room_id,subject)
            SELECT 'retained-'||i,'subject-retained-'||i FROM n;",
    );
    let empty_with_retained = count_steps(&[]);

    seed(
        "INSERT INTO room_hub_queue VALUES
          (1,'unknown','subject-unknown',0,x'01',NULL),
          (2,'faulted','subject-faulted',0,x'02',NULL),
          (4,'r','subject-r',0,x'04','key_unavailable');",
    );
    let shallow = count_steps(&[4]);
    seed(
        "WITH RECURSIVE n(i) AS (VALUES(5) UNION ALL SELECT i+1 FROM n WHERE i<2004)
          INSERT INTO room_hub_queue SELECT i,'r','subject-r',i-1,x'05',NULL FROM n;",
    );
    let deep = count_steps(&[4]);
    assert!(
        shallow > 0 && deep <= shallow + 16,
        "adding 2000 tail rows grew discovery work from {shallow} to {deep} VM steps"
    );
    assert!(empty > 0 && empty_with_retained <= empty + 16,
        "retaining 2000 subjects grew empty-queue discovery work from {empty} to {empty_with_retained} VM steps");

    seed("INSERT INTO room_hub_queue VALUES (3,'s','subject-s',0,x'03',NULL);");
    let more_rooms = count_steps(&[3, 4]);
    assert!(
        more_rooms > deep,
        "another queued room did not increase discovery work: {deep} to {more_rooms} VM steps"
    );
}

#[test]
fn hub_backlog_commits_one_delivery_per_write_transaction() {
    const ROOMS: u64 = 20;
    const DELIVERIES: u64 = 2_000;
    let (_dir, store, _) = fixture("hub-intake-backlog", ROOMS as usize);
    let feed = store.change_feed();
    let start = feed.current_seq();
    for seq in 1..=DELIVERIES {
        let room = room_id((seq % ROOMS) as usize);
        let (delivery, opened) = message(
            &room,
            seq,
            seq.saturating_sub(ROOMS),
            HubRoomPayload::Read {
                n: seq as i64,
                event_id: None,
            },
        );
        assert_eq!(
            store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
            HubIntake::Applied
        );
        // The feed advances once per committed transaction, independently of
        // the number of row changes (cursor, read position and receipt).
        assert_eq!(feed.current_seq(), start + seq);
        assert_eq!(store.hub_room_checkpoint().unwrap(), seq);
    }
    store
        .with_read(|conn| {
            let (records, rooms): (u64, u64) = conn.query_row(
                "SELECT count(*), count(DISTINCT room_id) FROM room_hub_receipt",
                [],
                |r| Ok((crate::sql_int::get(r, 0)?, crate::sql_int::get(r, 1)?)),
            )?;
            assert_eq!((records, rooms), (DELIVERIES, ROOMS));
            Ok(())
        })
        .unwrap();
}

#[test]
fn hub_ack_boundary_follows_each_applied_or_deduped_delivery() {
    let (_dir, store, _) = fixture("hub-intake-ack", 1);
    let room = room_id(0);
    let make = |seq, prev| {
        message(
            &room,
            seq,
            prev,
            HubRoomPayload::Read {
                n: seq as i64,
                event_id: None,
            },
        )
    };
    let (one, opened_one) = make(1, 0);
    let (two, opened_two) = make(2, 1);
    assert_eq!(
        store.hub_room_intake(&one, &opened_one, 20_000).unwrap(),
        HubIntake::Applied
    );
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER fail_second_receipt BEFORE INSERT ON room_hub_receipt
         WHEN NEW.event_id='event-2' BEGIN SELECT RAISE(ABORT,'second receipt failed'); END;",
            )
        })
        .unwrap();
    assert!(store.hub_room_intake(&two, &opened_two, 20_000).is_err());
    assert_eq!(store.hub_room_checkpoint().unwrap(), 1);
    store.with_read(|conn| {
        let (read, previous): (i64, u64) = conn.query_row(
            "SELECT read_seq,received_through FROM room_operator_read_position JOIN room_hub_subject USING(room_id) WHERE room_id=?1",
            [&room], |r| Ok((r.get(0)?, crate::sql_int::get(r, 1)?)),
        )?;
        assert_eq!((read, previous), (1, 1));
        Ok(())
    }).unwrap();
    store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_second_receipt"))
        .unwrap();
    assert_eq!(
        store.hub_room_intake(&two, &opened_two, 20_000).unwrap(),
        HubIntake::Applied
    );
    assert_eq!(
        store.hub_room_intake(&two, &opened_two, 20_000).unwrap(),
        HubIntake::Ignored
    );
    // A publisher retry can repeat an event id at a different stream position.
    let duplicate = HubRoomDelivery {
        stream_seq: 3,
        ..two
    };
    let HubRoomOpen::Opened(_, record) = opened_two else {
        unreachable!()
    };
    let opened_duplicate = HubRoomOpen::Opened(record.clear(1, 2), record);
    assert_eq!(
        store
            .hub_room_intake(&duplicate, &opened_duplicate, 20_000)
            .unwrap(),
        HubIntake::Ignored
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), 3);
    let (four, opened_four) = make(4, 3);
    assert_eq!(
        store.hub_room_intake(&four, &opened_four, 20_000).unwrap(),
        HubIntake::Applied
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), 4);
    let seqs = store
        .with_read(|conn| {
            conn.prepare("SELECT hub_seq FROM room_hub_receipt ORDER BY hub_seq")?
                .query_map([], |r| crate::sql_int::get::<u64>(r, 0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(seqs, [1, 2, 4]);
}

fn seed_old_posts(store: &AlfonsoCoreStore, room: &str, count: i64, at: i64) -> i64 {
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        let before: i64 = tx.query_row(crate::rooms::ROOM_HEAD_SEQ_SQL, [room], |r| r.get(0))?;
        tx.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?3)
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at,event_id,author_agent_id)
             SELECT ?1,?2+i,'post','member','opencode','seat-'||(i%39),json_object('text',?5),?4,'old-'||i,'agent-'||(i%39) FROM n",
            params![room, before, count, at, "x".repeat(1_000)],
        )?;
        tx.commit()?;
        Ok(before + 1)
    }).unwrap()
}

fn seed_members(store: &AlfonsoCoreStore, room: &str) {
    store.with_conn(|conn| conn.execute(
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<38)
         INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at,agent_id)
         SELECT ?1,'seat-key-'||i,'opencode','seat-'||i,'member','accepted',1000,1000,'agent-'||i FROM n",
        [room],
    )).unwrap();
}

#[test]
fn hub_enter_reads_bounded_presence_history() {
    use crate::room_hub::HubRoomCommand;
    use prefrontal_core::rooms::EnterRoomInput;

    const HISTORY: i64 = 4_000;
    let (_dir, store, owner) = fixture("hub-intake-long-presence", 1);
    let room = room_id(0);
    seed_members(&store, &room);
    store
        .with_conn(|conn| {
            let head: i64 =
                conn.query_row(crate::rooms::ROOM_HEAD_SEQ_SQL, [&room], |r| r.get(0))?;
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<?3)
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                 author_session_id,body_json,created_at)
             SELECT ?1,?2+i+1,CASE WHEN i%2=0 THEN 'leave' ELSE 'enter' END,'member',
                 'opencode',CASE WHEN i=0 THEN 'channel-owner' ELSE 'seat-1' END,'{}',2000+i
             FROM n",
                params![room, head, HISTORY],
            )
        })
        .unwrap();
    let before = store.get_room(&room).unwrap().unwrap();
    assert!(!before.entered_members.contains(&owner));

    let steps = Arc::new(AtomicUsize::new(0));
    store
        .with_conn_mut(|conn| {
            let steps = steps.clone();
            conn.progress_handler(
                1_000,
                Some(move || {
                    steps.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
        })
        .unwrap();
    let (delivery, opened) = message(
        &room,
        1,
        0,
        HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Enter {
                caller: owner.clone(),
                input: EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: None,
                },
            }),
        },
    );
    crate::rooms::presence_fold_counters::reset();
    let result = store.hub_room_intake(&delivery, &opened, 20_000);
    let rows = crate::rooms::presence_fold_counters::event_rows_loaded();
    store
        .with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>))
        .unwrap();

    assert_eq!(result.unwrap(), HubIntake::Applied);
    let after = store.get_room(&room).unwrap().unwrap();
    assert_eq!(after.head_seq, before.head_seq + 1);
    assert_eq!(after.entered_members, vec![owner]);
    let ticks = steps.load(Ordering::Relaxed);
    println!("hub enter after {HISTORY} unrelated presence events: {rows} presence rows, {ticks} thousand VM step ticks");
    assert!(rows <= 2, "decoded {rows} presence rows for one hub enter");
    assert!(
        ticks < 20,
        "writer ran {ticks} thousand VM steps for one hub enter"
    );
}

#[test]
fn hub_post_writer_does_not_scan_or_decode_old_channel_posts() {
    const POSTS: i64 = 23_000;
    const CONTROLS: i64 = 70;
    let (_dir, store, owner) = fixture("hub-intake-large-channel", 170);
    let room = room_id(0);
    seed_members(&store, &room);
    let first_post = seed_old_posts(&store, &room, POSTS, 1_000);
    store
        .with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?3)
         INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
             author_session_id,body_json,created_at,author_agent_id)
         SELECT ?1,?2+i,'signal','member','opencode','seat-1',
             '{\"kind\":\"ACK\"}',1600,'agent-1' FROM n",
                params![room, first_post + POSTS - 1, CONTROLS],
            )
        })
        .unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    store
        .with_conn_mut(|conn| {
            let steps = steps.clone();
            conn.progress_handler(
                1_000,
                Some(move || {
                    steps.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
        })
        .unwrap();
    let (delivery, opened) = message(&room, 1, 0, post(owner, Some(first_post)));
    store.take_max_writer_hold_for_rehearsal();
    let result = store.hub_room_intake(&delivery, &opened, 20_000);
    let hold = store.take_max_writer_hold_for_rehearsal();
    store
        .with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>))
        .unwrap();
    assert_eq!(result.unwrap(), HubIntake::Applied);
    let steps = steps.load(Ordering::Relaxed);
    println!("writer for the channel reply after {POSTS} posts and {CONTROLS} controls: {hold:?}, {steps} thousand-step ticks");
    assert!(
        steps < 50,
        "writer ran {steps} thousand VM steps for one post"
    );
    store.with_read(|conn| {
        let (recipients, reply_wakes): (i64, i64) = conn.query_row(
            "SELECT count(*), coalesce(sum(wake AND agent_id='agent-1'),0) FROM room_hub_recipient WHERE room_id=?1",
            [&room], |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!((recipients, reply_wakes), (39, 1));
        Ok(())
    }).unwrap();
}

#[test]
fn slow_hub_delivery_reports_writer_phases_only_above_slow_threshold() {
    let (_dir, store, owner) = fixture("hub-intake-slow-writer-log", 2);
    let (delivery, opened) = message(&room_id(0), 1, 0, post(owner.clone(), None));
    let fast = slow_room_write::capture(&[(Step::Commit, 2_000)], || {
        assert_eq!(
            store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
            HubIntake::Applied
        );
    });
    assert!(fast.is_empty(), "the slow threshold is exclusive");

    let room = room_id(1);
    seed_members(&store, &room);
    let (delivery, opened) = message(&room, 2, 0, post(owner, None));
    let lines = slow_room_write::capture(
        &[
            (Step::HubApply, 50),
            (Step::HubFanout, 125),
            (Step::HubReserveSeats, 25),
            (Step::BoardGen, 75),
            (Step::Commit, 1_800),
        ],
        || {
            assert_eq!(
                store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
                HubIntake::Applied
            );
        },
    );
    assert_eq!(lines.len(), 1, "{lines:?}");
    let line = &lines[0];
    assert!(
        line.starts_with(&format!(
            "slow_hub_delivery room={room} kind=post history_read_ms="
        )),
        "{line}"
    );
    for field in [
        "intake_settle:100",
        "fanout:125",
        "reserve_seats:25",
        "board_gen:75",
        "commit:1800",
        "total_ms=2125",
    ] {
        assert!(line.contains(field), "missing {field}: {line}");
    }
    assert_eq!(store.hub_room_checkpoint().unwrap(), 2);
}

#[test]
fn hub_post_reprepares_when_history_is_replaced_at_the_same_head() {
    let (_dir, store, owner) = fixture("hub-intake-reader-fence", 1);
    let room = room_id(0);
    let seq = seed_old_posts(&store, &room, 1, 19_999);
    let changed_room = room.clone();
    AFTER_POST_READ.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |store| {
            assert_eq!(store.hub_room_checkpoint().unwrap(), 0);
            store.with_conn(|conn| {
                conn.execute(
                    "UPDATE room_events SET author_session_id='channel-owner' WHERE room_id=?1 AND seq=?2",
                    params![changed_room, seq],
                )
            }).unwrap();
        }));
    });
    let (delivery, opened) = message(&room, 1, 0, post(owner, None));
    // The replacement makes this post too soon after the author's last post.
    assert_eq!(
        store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
        HubIntake::Rejected
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), 1);
}

#[test]
fn hub_post_defers_after_three_stale_snapshots_without_advancing_checkpoint() {
    fn invalidate_next_reader_snapshot(attempts: Arc<AtomicUsize>, prior_post: i64) {
        AFTER_POST_READ.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |store| {
                let attempt = attempts.fetch_add(1, Ordering::Relaxed) + 1;
                assert!(
                    attempt <= 3,
                    "attempt {attempt} exceeded the bounded retry budget"
                );
                assert_eq!(store.hub_room_checkpoint().unwrap(), 0);
                store
                    .with_conn(|conn| {
                        if attempt == 3 {
                            // Reusing the last reader snapshot would rate-limit the post.
                            // Changing the author keeps the head fixed but clears the limit.
                            return conn.execute(
                                "UPDATE room_events SET author_session_id='seat-1' WHERE room_id=?1 AND seq=?2",
                                params![room_id(0), prior_post],
                            );
                        }
                        conn.execute(
                            "UPDATE room_wake_read_revision SET revision=revision+1 WHERE singleton=1",
                            [],
                        )
                    })
                    .unwrap();
                invalidate_next_reader_snapshot(attempts, prior_post);
            }));
        });
    }

    let (_dir, store, owner) = fixture("hub-intake-history-contention", 1);
    let room = room_id(0);
    let prior_post = seed_old_posts(&store, &room, 1, 19_999);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE room_events SET author_session_id=?3 WHERE room_id=?1 AND seq=?2",
                params![room, prior_post, owner.session_id],
            )
        })
        .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    invalidate_next_reader_snapshot(attempts.clone(), prior_post);
    let (delivery, opened) = message(&room, 1, 0, post(owner, None));
    let result = store.hub_room_intake(&delivery, &opened, 20_000);
    AFTER_POST_READ.with(|hook| hook.borrow_mut().take());
    assert_eq!(attempts.load(Ordering::Relaxed), 3);
    assert_eq!(result.unwrap(), HubIntake::RetryHistory);
    assert_eq!(store.hub_room_checkpoint().unwrap(), 0);
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
    assert_eq!(
        store.hub_room_intake(&delivery, &opened, 20_000).unwrap(),
        HubIntake::Applied
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), 1);
}

#[test]
fn hub_queued_post_defers_after_three_stale_snapshots_without_marking_it_stuck() {
    fn invalidate_next_reader_snapshot(remaining: usize) {
        if remaining > 0 {
            AFTER_POST_READ.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move |store| {
                    store
                        .with_conn(|conn| {
                            conn.execute(
                                "UPDATE room_wake_read_revision SET revision=revision+1",
                                [],
                            )
                        })
                        .unwrap();
                    invalidate_next_reader_snapshot(remaining - 1);
                }));
            });
        }
    }

    let (_dir, store, owner) = fixture("hub-queued-history-contention", 1);
    let room = room_id(0);
    let (delivery, opened) = message(&room, 1, 0, post(owner, None));
    assert_eq!(
        store
            .hub_room_intake(
                &delivery,
                &HubRoomOpen::KeyUnavailable { room_id: room },
                20_000
            )
            .unwrap(),
        HubIntake::Held
    );
    let head = store.hub_room_queue_heads().unwrap().pop().unwrap();
    invalidate_next_reader_snapshot(3);
    assert_eq!(
        store.hub_room_apply_queued(&head, &opened, 20_000).unwrap(),
        HubIntake::RetryHistory
    );
    assert!(!store.hub_room_queue_is_stuck(1).unwrap());
    assert_eq!(
        store.hub_room_queue_heads().unwrap()[0].delivery.stream_seq,
        1
    );
    assert_eq!(
        store.hub_room_apply_queued(&head, &opened, 20_000).unwrap(),
        HubIntake::Applied
    );
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
    assert_eq!(store.hub_room_checkpoint().unwrap(), 1);
}

#[test]
fn a_post_lost_in_a_published_gap_notifies_its_author_once() {
    let (_dir, store, owner) = fixture("hub-gap-notice", 1);
    let room = room_id(0);
    let (_, HubRoomOpen::Opened(_, record)) = message(&room, 2, 1, post(owner, None)) else {
        unreachable!();
    };
    store.with_conn(|conn| {
        let conn = crate::board_generations::transaction(conn)?;
        conn.execute_batch(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
                 VALUES('sender','Sender','sender','head',1,1);
             INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq)
                 VALUES('post','hub_room','published','room_hub_live','rm_channel_0',1000,1001,2);",
        )?;
        conn.execute(
            "INSERT INTO room_hub_pending(room_id,event_id,payload_json,outbox_seq,delayed_post_sender)
             SELECT ?1,?2,?3,outbox_seq,'sender' FROM bus_outbox WHERE msg_id='post'",
            params![room, record.event_id, serde_json::to_string(&record).unwrap()],
        )?;
        gap_after(&conn, &room, 1, 2, 20_000)?;
        gap_after(&conn, &room, 1, 2, 20_001)?;
        let notices: i64 = conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE target_id='sender' AND idempotency_key=?1",
            [format!("room_hub_delayed_post:{}:withdrawn", record.event_id)],
            |row| row.get(0),
        )?;
        assert_eq!(notices, 1);
        conn.commit()
    }).unwrap();
}

#[test]
fn hub_gap_queries_seek_only_the_affected_rooms_outbox() {
    let (_dir, store, _) = fixture("hub-intake-gap-plans", 170);
    let room = room_id(0);
    seed_members(&store, &room);
    seed_old_posts(&store, &room, 20_000, 1_000);
    store.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,created_at)
             SELECT 'hub-pending-'||room_id,'hub_room','room_hub_live',room_id,1000 FROM rooms;
             INSERT INTO bus_outbox(msg_id,family,subject,object_kind,object_key,created_at,published_at,stream_seq)
             SELECT 'hub-published-'||room_id,'hub_room','published','room_hub_live',room_id,1000,1001,rowid
             FROM rooms;
             INSERT INTO room_hub_pending(room_id,event_id,payload_json,outbox_seq)
             SELECT object_key,msg_id,'{}',outbox_seq FROM bus_outbox WHERE family='hub_room';
             ANALYZE;",
        )?;
        let explain = |sql: &str, values: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<String> {
            Ok(conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(values, |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n"))
        };
        let quarantine = explain(QUARANTINE_ROOM_OUTBOX_SQL, &[&room, &20_000, &"gapped"])?;
        println!("Quarantine plan:\n{quarantine}");
        assert!(quarantine.contains("bus_outbox_hub_room_pending_key (object_key=?)"));
        let reject = explain(crate::room_hub::pending::PUBLISHED_GAP_SQL, &[&room, &0, &100_000])?;
        println!("Published gap plan:\n{reject}");
        assert!(reject.contains("SEARCH p USING INDEX sqlite_autoindex_room_hub_pending_1 (room_id=?)"));
        assert!(reject.contains("SEARCH o USING INTEGER PRIMARY KEY (rowid=?)"));
        Ok(())
    }).unwrap();
}
