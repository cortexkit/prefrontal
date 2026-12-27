use super::*;
use crate::room_hub::{
    hub_room_subject, HubIntake, HubRoomCommand, HubRoomDelivery, HubRoomOpen, HubRoomPayload,
    HubRoomRecord,
};
use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomStore};

const LOCAL: &str = "00000000000000000000000000000001";
const ORIGIN: &str = "00000000000000000000000000000002";

fn claim(
    chair: &RoomIdentity,
    input: CreateRoomInput,
    seq: u64,
    previous: u64,
) -> (HubRoomDelivery, HubRoomOpen) {
    let room_id = input.room_id.clone().unwrap();
    let subject = hub_room_subject(&room_id).unwrap();
    let record = HubRoomRecord {
        room_id,
        event_id: format!("claim-{seq}"),
        origin_box: ORIGIN.into(),
        created_at: 1_000,
        payload: HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Create {
                chair: chair.clone(),
                input,
                operator: None,
            }),
        },
        reseed: None,
    };
    (
        HubRoomDelivery {
            stream_seq: seq,
            subject,
            wire: Vec::new(),
        },
        HubRoomOpen::Opened(record.clear(1, previous), Box::new(record)),
    )
}

#[test]
fn shared_repair_terminates_when_its_subject_history_is_gone() {
    for head in [0, 1] {
        let dir = crate::ScratchDir::new("hub-repair-empty-subject");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "hub-repair-empty-subject",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store.adopt_daemon_machine_id(LOCAL, 1).unwrap();
        let chair = RoomIdentity::new("opencode", "channel-owner");
        let input = |room: &str| {
            let mut input = CreateRoomInput::meeting(room, vec![]);
            input.room_id = Some(room.into());
            input.mode = RoomKind::Channel;
            input.now = Some(1_000);
            input
        };
        let lost = "rm_a_expired";
        let next = "rm_b_next";
        for (room, first, seq) in [(lost, 1, 7), (next, 9, 11)] {
            let (delivery, open) = claim(&chair, input(room), first, 0);
            assert_eq!(
                store.hub_room_intake(&delivery, &open, 10_000).unwrap(),
                HubIntake::Applied
            );
            let (delivery, open) = claim(&chair, input(room), seq, seq - 1);
            assert_eq!(
                store.hub_room_intake(&delivery, &open, 20_000).unwrap(),
                HubIntake::Gapped
            );
            assert_eq!(
                store.hub_room_repair(room, 20_001).unwrap(),
                HubRepairDisposition::RebuildingCopy
            );
        }
        let job = store.hub_room_next_repair().unwrap().unwrap();
        assert_eq!(job.room_id, lost);
        if head != 0 {
            // A surviving prefix can build a partial copy, but cannot reach the
            // known live frontier after the hub loses the tail.
            let (delivery, open) = claim(&chair, input(lost), head, 0);
            assert_eq!(
                store
                    .hub_room_replay_intake(&job, &delivery, &open, 20_002, false)
                    .unwrap(),
                HubIntake::Applied
            );
            assert!(store.get_room(lost).unwrap().is_some());
        }
        assert!(
            store.hub_room_finish_repair(&job, head, 20_003).unwrap(),
            "no surviving delivery can advance this repair's replay cursor"
        );
        assert!(store.get_room(lost).unwrap().is_none());
        let notices = store
            .list_user_notices_for_sender("module", "prefrontal", 10)
            .unwrap();
        assert!(notices.iter().any(|notice| {
            notice.title == "This computer’s copy of room “rm_a_expired” was removed, because it couldn’t be rebuilt."
                && notice.person_words().unwrap()["body"]["values"]["why"] == "incomplete"
        }));
        assert_eq!(store.hub_room_next_repair().unwrap().unwrap().room_id, next);
    }
}

fn repair_fixture(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store.adopt_daemon_machine_id(LOCAL, 1).unwrap();
    (dir, store)
}

#[test]
fn starting_room_repair_resolves_the_fault_alert() {
    let (_dir, store) = repair_fixture("hub-repair-clears-fault-alert");
    let chair = RoomIdentity::new("opencode", "channel-owner");
    let room = "rm_repair_alert";
    for (seq, prev, now, expected) in [
        (1, 0, 10_000, HubIntake::Applied),
        (3, 2, 20_000, HubIntake::Gapped),
    ] {
        let (delivery, open) = claim(&chair, channel_input(room), seq, prev);
        assert_eq!(
            store.hub_room_intake(&delivery, &open, now).unwrap(),
            expected
        );
    }
    let key = super::super::framed_room_effect_id("room_hub", &[room, "gapped", "1"]);
    let alert = || {
        store
            .get_user_notice_by_key("module", "prefrontal", &key)
            .unwrap()
            .unwrap()
    };
    assert_eq!(alert().resolved_at, None);
    assert_eq!(
        store.hub_room_repair(room, 20_001).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    assert_eq!(alert().resolved_at, Some(20_001));
}

fn channel_input(room: &str) -> CreateRoomInput {
    let mut input = CreateRoomInput::meeting(room, vec![]);
    input.room_id = Some(room.into());
    input.mode = RoomKind::Channel;
    input.now = Some(1_000);
    input
}

/// A post by the chair from the computer that created the room, a minute after
/// the previous one so the channel's post rate limit admits it.
fn chair_post(
    chair: &RoomIdentity,
    room: &str,
    seq: u64,
    previous: u64,
) -> (HubRoomDelivery, HubRoomOpen) {
    let record = HubRoomRecord {
        room_id: room.into(),
        event_id: format!("post-{seq}"),
        origin_box: ORIGIN.into(),
        created_at: 20_000 + seq as i64 * 60_000,
        payload: HubRoomPayload::Post {
            author: chair.clone(),
            author_agent_id: None,
            input: prefrontal_core::rooms::RoomPostInput {
                text: format!("post {seq}"),
                reply_to_seq: None,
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
        },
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

fn count(store: &AlfonsoCoreStore, sql: &str, room: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [room], |row| row.get::<_, i64>(0)))
        .unwrap()
}

fn posts(store: &AlfonsoCoreStore, room: &str) -> i64 {
    count(
        store,
        "SELECT count(*) FROM room_events WHERE room_id=?1 AND kind='post'",
        room,
    )
}

/// The notice `hub_room_finish_repair` posted at `at`.
fn finish_notice(store: &AlfonsoCoreStore, at: i64) -> crate::UserNotice {
    store
        .list_user_notices_for_sender("module", "prefrontal", 10)
        .unwrap()
        .into_iter()
        .find(|notice| notice.created_at == at)
        .expect("repair completion must notify the operator")
}

const GAP_WHY: &str =
    "The shared history has a gap, or two computers have different versions of the same room.";
const UNCHANGED: &str = "Its messages here are unchanged";

/// The hub's copy of a subject has lost its oldest deliveries (for example to
/// stream retention while this computer was offline), so the first live
/// delivery after the local copy gaps. Repair discards the local copy and
/// replays from the hub, whose history now starts after the gap too, so the
/// replay gaps again and rebuilds nothing. The completion notice must say the
/// copy was removed, not that its messages are unchanged.
#[test]
fn shared_repair_does_not_claim_missing_messages_are_unchanged() {
    let (_dir, store) = repair_fixture("hub-repair-truncated-history");
    let room = "rm_repair_truncated";
    let chair = RoomIdentity::new("opencode", "channel-owner");
    let input = channel_input(room);

    let (first, opened_first) = claim(&chair, input.clone(), 1, 0);
    assert_eq!(
        store
            .hub_room_intake(&first, &opened_first, 10_000)
            .unwrap(),
        HubIntake::Applied
    );
    let (later, opened_later) = claim(&chair, input, 7, 6);
    assert_eq!(
        store
            .hub_room_intake(&later, &opened_later, 20_000)
            .unwrap(),
        HubIntake::Gapped
    );
    let events = || {
        count(
            &store,
            "SELECT count(*) FROM room_events WHERE room_id=?1",
            room,
        )
    };
    let rooms = || count(&store, "SELECT count(*) FROM rooms WHERE room_id=?1", room);
    // The gapped copy is still stored here; the operator's observer read
    // serves it.
    let old_events = events();
    assert!(old_events > 0);
    assert_eq!(rooms(), 1);
    // A post that had to wake a head: discarding the copy must take its row
    // too, or it would name a post of the rebuilt room by sequence number.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO inbox_room_mandatory_post(room_id,agent_id,post_seq) VALUES(?1,'head',1)",
                [room],
            )
        })
        .unwrap();

    assert_eq!(
        store.hub_room_repair(room, 20_001).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM inbox_room_mandatory_post WHERE room_id=?1",
            room
        ),
        0
    );
    let job = store.hub_room_next_repair().unwrap().unwrap();
    // The hub's history now starts at delivery 7, whose predecessor is gone.
    assert_eq!(
        store
            .hub_room_replay_intake(&job, &later, &opened_later, 20_002, false)
            .unwrap(),
        HubIntake::Gapped
    );
    assert!(store.hub_room_finish_repair(&job, 7, 20_003).unwrap());

    let finished = finish_notice(&store, 20_003);
    let removed = old_events - events();
    assert!(
        !(finished.body.as_deref().unwrap().contains(UNCHANGED) && removed > 0),
        "repair removed {removed} of {old_events} messages (room rows left: {}), but the notice says: {finished:?}",
        rooms(),
    );
    assert_eq!(rooms(), 0);
    assert_eq!(
        finished.person_words().unwrap()["title"]["code"],
        "room_copy_removed"
    );
    assert_eq!(finished.body.as_deref(), Some(GAP_WHY));
}

/// The live copy holds the create and two posts, then gaps. The repair's
/// replay applies the create and the first post, then gaps where the hub lost
/// the second: the rebuilt copy has one post of two. With `full`, the replay
/// brings both posts back before it gaps, so the copy is as it was.
fn repair_that_gaps_after_replaying(
    label: &str,
    room: &str,
    full: bool,
) -> (crate::UserNotice, i64) {
    let (_dir, store) = repair_fixture(label);
    let chair = RoomIdentity::new("opencode", "channel-owner");
    let live = [
        claim(&chair, channel_input(room), 1, 0),
        chair_post(&chair, room, 2, 1),
        chair_post(&chair, room, 3, 2),
    ];
    for (delivery, opened) in &live {
        assert_eq!(
            store.hub_room_intake(delivery, opened, 10_000).unwrap(),
            HubIntake::Applied
        );
    }
    let gap = claim(&chair, channel_input(room), 7, 6);
    assert_eq!(
        store.hub_room_intake(&gap.0, &gap.1, 20_000).unwrap(),
        HubIntake::Gapped
    );
    assert_eq!(posts(&store, room), 2);

    assert_eq!(
        store.hub_room_repair(room, 20_001).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    let job = store.hub_room_next_repair().unwrap().unwrap();
    let replayed = if full { 3 } else { 2 };
    for (delivery, opened) in &live[..replayed] {
        assert_eq!(
            store
                .hub_room_replay_intake(&job, delivery, opened, 20_002, false)
                .unwrap(),
            HubIntake::Applied
        );
    }
    assert_eq!(
        store
            .hub_room_replay_intake(&job, &gap.0, &gap.1, 20_002, false)
            .unwrap(),
        HubIntake::Gapped
    );
    assert!(store.hub_room_finish_repair(&job, 7, 20_003).unwrap());
    (finish_notice(&store, 20_003), posts(&store, room))
}

#[test]
fn shared_repair_reports_a_copy_it_rebuilt_only_in_part() {
    let room = "rm_repair_partial";
    let (finished, rebuilt) = repair_that_gaps_after_replaying("hub-repair-partial", room, false);
    assert_eq!(rebuilt, 1);
    assert_eq!(
        finished.person_words().unwrap()["title"]["code"],
        "room_partly_rebuilt"
    );
    assert_eq!(finished.body.unwrap(), format!("{GAP_WHY} Posts back here: 1 of 2. The others can’t be read on this computer any more."));
}

#[test]
fn shared_repair_that_rebuilt_every_post_still_reports_them_unchanged() {
    let room = "rm_repair_full";
    let (finished, rebuilt) = repair_that_gaps_after_replaying("hub-repair-full", room, true);
    assert_eq!(rebuilt, 2);
    assert_eq!(
        finished.title,
        format!("This computer’s copy of room “{room}” is still damaged.")
    );
    assert_eq!(finished.body.unwrap(), format!("{GAP_WHY} {UNCHANGED}."));
}
