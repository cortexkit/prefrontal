//! Who is told what when a damaged room is rebuilt from the hub's records after
//! the receipts of its old notices are gone.

use super::*;
use crate::inbox::{
    ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim, InboxTarget, ROOM_LIFECYCLE,
    ROOM_POST,
};
use crate::room_hub::{
    hub_room_subject, HubDriverPrecondition, HubIntake, HubRoomCommand, HubRoomDelivery,
    HubRoomOpen, HubRoomPayload, HubRoomRecord, HubWakeResidence,
};
use prefrontal_core::rooms::{
    CreateRoomInput, RoomIdentity, RoomInviteeInput, RoomKind, RoomPostInput, RoomStore,
    StartPolicy,
};

const LOCAL: &str = "00000000000000000000000000000001";
const ORIGIN: &str = "00000000000000000000000000000002";
const ROOM: &str = "rm_rebuilt";
const HEAD: &str = "head";
const DAY: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 100 * DAY;

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("hub-repair-old-notices");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "hub-repair-old-notices",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store.adopt_daemon_machine_id(LOCAL, 1).unwrap();
    store
        .register_inbox_test_head(HEAD, "opencode", "session-head")
        .unwrap();
    store
        .with_conn(|c| c.execute("UPDATE room_hub_store SET box_id=?1", [LOCAL]))
        .unwrap();
    store.hub_room_record_wake_start(0).unwrap();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    (dir, store)
}

fn chair() -> RoomIdentity {
    RoomIdentity::new("opencode", "channel-owner")
}

/// The hub's record `seq` of the room, written on the origin computer `days_ago`.
fn record(seq: u64, days_ago: i64, payload: HubRoomPayload) -> (HubRoomDelivery, HubRoomOpen) {
    let record = HubRoomRecord {
        room_id: ROOM.into(),
        event_id: format!("event-{seq}"),
        origin_box: ORIGIN.into(),
        created_at: NOW - days_ago * DAY,
        payload,
        reseed: None,
    };
    (
        HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(ROOM).unwrap(),
            wire: Vec::new(),
        },
        HubRoomOpen::Opened(record.clear(1, seq - 1), Box::new(record)),
    )
}

fn create(seq: u64, days_ago: i64) -> (HubRoomDelivery, HubRoomOpen) {
    let mut invitee = RoomInviteeInput::member("opencode", "session-head");
    invitee.agent_id = Some(HEAD.into());
    let mut input = CreateRoomInput::meeting("Rebuilt", vec![invitee]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.now = Some(NOW - days_ago * DAY);
    let command = HubRoomCommand::Create {
        chair: chair(),
        input,
        operator: None,
    };
    record(
        seq,
        days_ago,
        HubRoomPayload::State {
            command: Box::new(command),
        },
    )
}

fn post(seq: u64, days_ago: i64, text: &str) -> (HubRoomDelivery, HubRoomOpen) {
    let payload = HubRoomPayload::Post {
        author: chair(),
        author_agent_id: None,
        input: RoomPostInput {
            text: format!("@all {text}"),
            reply_to_seq: None,
            lease_generation: None,
            send_id: None,
            now: None,
        },
        operator: None,
        urgent: true,
        deliver: None,
        lane: None,
        verified: Vec::new(),
        via_flow: None,
        reply_event_id: None,
        writer_sends_alerts: true,
    };
    record(seq, days_ago, payload)
}

/// Like `create`, but a meeting that is cancelled unless it starts in time.
fn create_meeting(seq: u64, days_ago: i64) -> (HubRoomDelivery, HubRoomOpen) {
    let (_, HubRoomOpen::Opened(_, opened)) = create(seq, days_ago) else {
        unreachable!("create returns an opened record");
    };
    let mut payload = opened.payload;
    let HubRoomPayload::State { command } = &mut payload else {
        unreachable!("create is a state command");
    };
    let HubRoomCommand::Create { input, .. } = &mut **command else {
        unreachable!("create is a create command");
    };
    input.mode = RoomKind::Meeting;
    input.min_quorum = Some(2);
    input.start_policy = Some(StartPolicy::Cancel);
    record(seq, days_ago, payload)
}

/// The driver's record that nobody came to the meeting before its start deadline.
fn cancel(store: &AlfonsoCoreStore, seq: u64, days_ago: i64) -> (HubRoomDelivery, HubRoomOpen) {
    let room = store.get_room(ROOM).unwrap().unwrap().room;
    let command = HubRoomCommand::Deadline {
        observed: HubDriverPrecondition {
            state: room.state,
            stage_holder: None,
            stage_grant: None,
            agenda_position: 0,
            deadline: room.start_deadline_at,
            transition: "start_deadline".into(),
        },
    };
    record(
        seq,
        days_ago,
        HubRoomPayload::State {
            command: Box::new(command),
        },
    )
}

fn receive(store: &AlfonsoCoreStore, (delivery, open): &(HubRoomDelivery, HubRoomOpen), at: i64) {
    assert_eq!(
        store.hub_room_intake(delivery, open, at).unwrap(),
        HubIntake::Applied
    );
    queue_notices(store, at);
}

/// See that this computer holds the head, and queue what the head must be told.
fn queue_notices(store: &AlfonsoCoreStore, at: i64) {
    let held = HubWakeResidence::Held {
        holder_box: LOCAL.into(),
        generation: 1,
    };
    store
        .hub_room_resolve_wakes(&[(HEAD.into(), held)], i64::MAX, None, at)
        .unwrap();
    store.drain_room_post_fanout(64).unwrap();
}

/// The event numbers of the notices that wait for the head.
fn waiting(store: &AlfonsoCoreStore, family: &str) -> Vec<i64> {
    store
        .with_read(|c| {
            c.prepare(
                "SELECT json_extract(source_json,'$.room_fold.generation') FROM inbox_item
                 WHERE target_id=?1 AND family=?2 AND state='pending' ORDER BY insert_seq",
            )?
            .query_map([HEAD, family], |r| r.get(0))?
            .collect()
        })
        .unwrap()
}

/// The head was told everything that waits.
fn deliver_all(store: &AlfonsoCoreStore, at: i64) {
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=?1
                 WHERE state='pending'",
                [at],
            )?;
            c.execute(
                "UPDATE room_members SET inbox_delivered_seq=
                   (SELECT max(seq) FROM room_events e WHERE e.room_id=room_members.room_id)
                 WHERE agent_id=?1",
                [HEAD],
            )
        })
        .unwrap();
}

fn age_out(store: &AlfonsoCoreStore) {
    store.prune_inbox_receipts(NOW).unwrap();
    for _ in 0..8 {
        store.prune_inbox_finished_items(NOW).unwrap();
    }
    store.prune_spent_room_hub_recipients(NOW).unwrap();
}

/// Lose a record on the way, so that the room is damaged, and rebuild it from
/// all of the hub's records.
fn rebuild(store: &AlfonsoCoreStore, records: &[(HubRoomDelivery, HubRoomOpen)]) {
    let (last, opened) = records.last().unwrap();
    assert_eq!(
        store.hub_room_intake(last, opened, NOW).unwrap(),
        HubIntake::Gapped
    );
    assert_eq!(
        store.hub_room_repair(ROOM, NOW).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    let job = store.hub_room_next_repair().unwrap().unwrap();
    for (delivery, open) in records {
        assert_eq!(
            store
                .hub_room_replay_intake(&job, delivery, open, NOW, false)
                .unwrap(),
            HubIntake::Applied
        );
    }
    assert!(store
        .hub_room_finish_repair(&job, last.stream_seq, NOW)
        .unwrap());
    queue_notices(store, NOW);
}

fn event_seq(store: &AlfonsoCoreStore, text: &str) -> i64 {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT seq FROM room_events WHERE json_extract(body_json,'$.text')=?1",
                [format!("@all {text}")],
                |r| r.get(0),
            )
        })
        .unwrap()
}

/// The posts the head is shown with its next notice.
fn claim(store: &AlfonsoCoreStore) -> Vec<String> {
    let ids: Vec<String> = store
        .with_read(|c| {
            c.prepare("SELECT item_id FROM inbox_item WHERE state='pending'")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap();
    let claim = store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(HEAD.into()),
            candidate_ids: ids,
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "test".into(),
                sequence: 1,
                idle: true,
                capabilities: serde_json::json!({}),
            },
            ride_only_ids: vec![],
            now_ms: NOW,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = claim else {
        panic!("the untold posts must be claimable, got {claim:?}");
    };
    assert_eq!(claim.folds[0].omitted_from_seq, 0);
    claim.folds[0]
        .posts
        .iter()
        .map(|post| post.body["text"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn a_rebuilt_room_tells_an_untold_post_once_and_no_old_post_again() {
    let (_dir, store) = fixture();
    let old = [
        create(1, 60),
        post(2, 50, "told long ago"),
        post(3, 40, "told long ago too"),
    ];
    for (record, days_ago) in old.iter().zip([60, 50, 40]) {
        receive(&store, record, NOW - days_ago * DAY);
        deliver_all(&store, NOW - days_ago * DAY);
    }
    age_out(&store);
    let notices = |sql: &str| -> i64 {
        store
            .with_read(|c| c.query_row(sql, [], |r| r.get(0)))
            .unwrap()
    };
    assert_eq!(notices("SELECT count(*) FROM inbox_receipt"), 0);
    assert_eq!(notices("SELECT count(*) FROM inbox_item"), 0);

    // Record 4 never arrived here; record 5 shows that something is missing.
    let mut records = Vec::from(old);
    records.push(post(4, 1, "from yesterday"));
    records.push(post(5, 0, "from today"));
    rebuild(&store, &records);

    // One notice carries both untold posts. The old ones are back in the room.
    let today = event_seq(&store, "from today");
    event_seq(&store, "told long ago");
    assert_eq!(waiting(&store, ROOM_POST), [today]);
    let told = claim(&store);
    assert_eq!(told, ["@all from yesterday", "@all from today"]);
}

#[test]
fn a_post_that_arrives_late_for_the_first_time_is_told_however_old_it_is() {
    let (_dir, store) = fixture();
    receive(&store, &create(1, 60), NOW);
    receive(&store, &post(2, 50, "late"), NOW);
    assert_eq!(waiting(&store, ROOM_POST), [event_seq(&store, "late")]);
}

#[test]
fn a_rebuilt_meeting_tells_its_end_only_if_it_is_recent() {
    let ended = |store: &AlfonsoCoreStore| -> i64 {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT seq FROM room_events WHERE kind='cancelled'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    let read = |seq, days_ago| {
        record(
            seq,
            days_ago,
            HubRoomPayload::Read {
                n: 1,
                event_id: None,
            },
        )
    };

    let (_dir, store) = fixture();
    let create = create_meeting(1, 60);
    receive(&store, &create, NOW - 60 * DAY);
    let end = cancel(&store, 2, 50);
    receive(&store, &end, NOW - 50 * DAY);
    assert_eq!(waiting(&store, ROOM_LIFECYCLE), [ended(&store)]);
    deliver_all(&store, NOW - 50 * DAY);
    age_out(&store);
    rebuild(&store, &[create, end, read(3, 1), read(4, 0)]);
    ended(&store);
    assert!(waiting(&store, ROOM_LIFECYCLE).is_empty());

    let (_dir, store) = fixture();
    let create = create_meeting(1, 60);
    receive(&store, &create, NOW - 60 * DAY);
    let end = cancel(&store, 2, 1);
    rebuild(&store, &[create, end, read(3, 0)]);
    assert_eq!(waiting(&store, ROOM_LIFECYCLE), [ended(&store)]);
}
