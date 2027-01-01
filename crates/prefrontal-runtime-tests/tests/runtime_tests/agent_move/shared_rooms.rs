//! Moves a head between two computers that share rooms through one hub, and
//! checks that it is told every post exactly once, on whichever computer.

use std::collections::BTreeMap;

use super::carried_content::{destination, export, package};
use super::incoming::{receive, Receiver};
use super::release::{release_request, BOX_A, BOX_B};
use super::vectors::{check_package_sample, ROOMS_TOLD};
use super::*;
use prefrontal_core::rooms::{
    CreateRoomInput, RoomIdentity, RoomInviteeInput, RoomKind, RoomMemberRole, RoomPostInput,
    StartPolicy,
};
use prefrontal_core_store::bus_outbox::{with_room_announce_context, RoomAnnounceContext};
use prefrontal_core_store::inbox::{BytesCommit, BytesReply, ReceiptOutcome, RenderedMember};
use prefrontal_core_store::room_hub::{
    hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen, HubRoomRecord, HubWakeResidence,
    HubWakeScan,
};

const BOX_C: &str = "cccccccccccccccccccccccccccccccc";
const HUB: &str = "abababababababababababababababababababababababababababababababab";
const ROOM: &str = "rm_shared";
const OTHER_ROOM: &str = "rm_other";

/// The rooms' posts come from a third computer. Each computer receives the
/// hub's stream in order, at its own pace.
struct Fleet {
    sender: Rig,
    stream: Vec<(HubRoomRecord, u64)>,
    last_in_room: BTreeMap<String, u64>,
    clock: std::cell::Cell<i64>,
}

impl Fleet {
    fn new() -> (Self, Rig, Rig) {
        let sender = destination();
        let a = Rig::with_machine("source-machine");
        let b = destination();
        for (rig, id) in [(&sender, BOX_C), (&a, BOX_A), (&b, BOX_B)] {
            rig.store.adopt_daemon_machine_id(id, 1).unwrap();
            rig.store.set_room_hub_unavailable(None);
            assert_eq!(rig.store.hub_room_box_id(1).unwrap().as_deref(), Some(id));
            rig.store.hub_room_record_wake_start(0).unwrap();
            rig.store.hub_room_observe_hub(Some((HUB, 1)), 1).unwrap();
        }
        let fleet = Self {
            sender,
            stream: Vec::new(),
            last_in_room: BTreeMap::new(),
            clock: std::cell::Cell::new(100_000),
        };
        (fleet, a, b)
    }

    /// Later than every room's coalescing window since the last call.
    fn now(&self) -> i64 {
        self.clock.set(self.clock.get() + 600_000);
        self.clock.get()
    }

    fn publish(&mut self) {
        while let Some(entry) = self.sender.store.hub_room_outbox_head(self.now()).unwrap() {
            let seq = self.stream.len() as u64 + 1;
            self.sender
                .store
                .hub_room_stamp(&entry, seq, self.now())
                .unwrap();
            let previous = self
                .last_in_room
                .insert(entry.record.room_id.clone(), seq)
                .unwrap_or(0);
            self.stream.push((entry.record, previous));
            assert_eq!(self.receive(&self.sender), [HubIntake::Applied]);
        }
    }

    fn receive(&self, rig: &Rig) -> Vec<HubIntake> {
        self.receive_without(rig, None)
    }

    /// Receive the rest of the stream, except for one message that got lost.
    fn receive_without(&self, rig: &Rig, lost: Option<u64>) -> Vec<HubIntake> {
        let from = rig.store.hub_room_checkpoint().unwrap();
        (from + 1..=self.stream.len() as u64)
            .filter(|seq| Some(*seq) != lost)
            .map(|seq| {
                let (record, previous) = &self.stream[usize::try_from(seq).unwrap() - 1];
                let delivery = HubRoomDelivery {
                    stream_seq: seq,
                    subject: hub_room_subject(&record.room_id).unwrap(),
                    wire: vec![],
                };
                let opened =
                    HubRoomOpen::Opened(record.clear(1, *previous), Box::new(record.clone()));
                rig.store
                    .hub_room_intake(&delivery, &opened, self.now())
                    .unwrap()
            })
            .collect()
    }

    fn create(&mut self, room: &str, mode: RoomKind) {
        let context = RoomAnnounceContext {
            caller: chair(),
            caller_directory: "/fixture".into(),
        };
        with_room_announce_context(&context, || {
            self.sender.store.admit_room_create(
                &chair(),
                &CreateRoomInput {
                    room_id: Some(room.into()),
                    start_policy: (mode == RoomKind::Meeting).then_some(StartPolicy::Cancel),
                    mode,
                    now: Some(self.now()),
                    ..CreateRoomInput::meeting(
                        room,
                        vec![RoomInviteeInput {
                            identity: RoomIdentity::new("pi", "session"),
                            agent_id: Some(AGENT.into()),
                            display_name: Some("Head".into()),
                            role: RoomMemberRole::Member,
                            last_route: None,
                        }],
                    )
                },
            )
        })
        .unwrap();
        self.publish();
    }

    /// Returns the post's number in the hub's stream.
    fn post(&mut self, room: &str, text: &str) -> u64 {
        self.sender
            .store
            .admit_room_post(
                room,
                &chair(),
                &RoomPostInput {
                    text: text.into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(self.now()),
                },
                false,
                None,
                &[],
            )
            .unwrap();
        self.publish();
        self.stream.len() as u64
    }

    /// One pass of the computer's wake loop, with who holds the head just read.
    fn observe(&self, rig: &Rig, holder: &str, generation: i64) {
        let readings = [(
            AGENT.to_owned(),
            HubWakeResidence::Held {
                holder_box: holder.into(),
                generation,
            },
        )];
        let newest = rig
            .store
            .hub_room_acquisition_needed(&readings)
            .unwrap()
            .then_some(self.stream.len() as u64);
        let (_, through) = rig
            .store
            .hub_room_wake_batch(HubWakeScan::Full, "", 64)
            .unwrap();
        rig.store
            .hub_room_resolve_wakes(&readings, through, newest, self.now())
            .unwrap();
        rig.store.drain_room_post_fanout(64).unwrap();
    }

    /// Give the head on this computer what waits for it, and return the texts
    /// of the room posts it was told.
    fn hear(&self, rig: &Rig) -> Vec<String> {
        self.hear_family(rig, "room_post")
    }

    fn hear_family(&self, rig: &Rig, family: &str) -> Vec<String> {
        let target = InboxTarget::Head(AGENT.into());
        let mut heard = Vec::new();
        for item in rig.store.inbox_pending_items(&target).unwrap() {
            if item.family != family {
                continue;
            }
            let epoch = rig.store.inbox_target_residence(&target).unwrap().unwrap();
            let claim = rig
                .store
                .inbox_claim(&InboxClaim {
                    target: target.clone(),
                    candidate_ids: vec![item.item_id.clone()],
                    trigger: ClaimTrigger::Wake,
                    expected_residence_epoch: epoch.epoch,
                    observation: ActivityObservation {
                        boot_id: "shared-rooms".into(),
                        sequence: 1,
                        idle: true,
                        capabilities: json!({}),
                    },
                    ride_only_ids: vec![],
                    now_ms: self.now(),
                })
                .unwrap();
            let ClaimReply::Claimed(claim) = claim else {
                panic!("the room post can't be delivered: {claim:?}");
            };
            if family == "room_post" {
                heard.extend(
                    claim.folds[0]
                        .posts
                        .iter()
                        .map(|post| post.body["text"].as_str().unwrap().to_owned()),
                );
            }
            let attempt_id = claim.attempt.attempt_id;
            let committed = rig
                .store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: attempt_id.clone(),
                    members: vec![RenderedMember {
                        item_id: item.item_id,
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    }],
                    bytes: vec![1],
                    bytes_hash: "shared-rooms".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: self.now(),
                })
                .unwrap();
            assert_eq!(committed, BytesReply::Ready);
            assert!(rig
                .store
                .inbox_mark_sending(&attempt_id, self.now())
                .unwrap());
            rig.store
                .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, self.now())
                .unwrap();
        }
        heard.sort();
        heard
    }

    /// A post in a room that the head has only just begun to be told of is
    /// approved by the pass after the one that found it.
    fn observe_and_hear(&self, rig: &Rig, holder: &str, generation: i64) -> Vec<String> {
        self.observe(rig, holder, generation);
        self.observe(rig, holder, generation);
        self.hear(rig)
    }
}

fn chair() -> RoomIdentity {
    RoomIdentity::new("pi", "chair")
}

fn waiting(rig: &Rig) -> i64 {
    rig.conn()
        .query_row(
            "SELECT (SELECT count(*) FROM room_post_fanout)+(SELECT count(*) FROM room_hub_recipient WHERE status<>'approved')
             +(SELECT count(*) FROM inbox_item WHERE target_id='head' AND family='room_post' AND state='pending')",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

async fn step(rig: &Rig, door: &Door, op: &str, cut: &str) {
    rig.call(door, op, &request(cut)).await.unwrap();
}

async fn release(rig: &Rig, door: &Door, cut: &str, holder: &str) {
    rig.call(door, "agent_data.release", &release_request(cut, holder))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_moved_head_is_told_every_shared_room_post_once() {
    let (mut fleet, a, b) = Fleet::new();
    for room in [ROOM, OTHER_ROOM] {
        fleet.create(room, RoomKind::Channel);
    }
    fleet.post(ROOM, "@Head told before the move");
    fleet.receive(&a);
    fleet.receive(&b);
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 41),
        ["@Head told before the move"]
    );
    fleet.observe(&b, BOX_A, 41);

    // Waiting in the old computer's inbox.
    fleet.post(ROOM, "@Head 1 waits in the inbox");
    fleet.receive(&a);
    fleet.observe(&a, BOX_A, 41);
    // Waiting in its fan-out.
    fleet.post(ROOM, "@Head 2 waits in the fan-out");
    fleet.receive(&a);
    a.conn()
        .execute(
            "INSERT INTO room_post_fanout(room_id,seq,agent_id,posted_at,wake,break_through,urgent,urgent_user_mention)
             SELECT room_id,seq,agent_id,posted_at,wake,0,0,0 FROM room_hub_recipient WHERE status<>'approved'",
            [],
        )
        .unwrap();
    a.sql("UPDATE room_hub_recipient SET status='approved'");
    // In a room that the old computer holds back, because it lost a message.
    let lost = fleet.post(OTHER_ROOM, "3 is ordinary and lost");
    fleet.post(OTHER_ROOM, "@Head 4 comes after the lost one");
    assert_eq!(fleet.receive_without(&a, Some(lost)), [HubIntake::Gapped]);
    fleet.receive(&b);
    fleet.observe(&b, BOX_A, 41);

    let door = Door::default();
    step(&a, &door, "agent_data.prepare", CUT).await;
    fleet.post(ROOM, "@Head 5 comes during the freeze");
    fleet.receive(&a);
    fleet.observe(&a, BOX_A, 41);
    step(&a, &door, "agent_data.export", CUT).await;
    check_package_sample(
        ROOMS_TOLD,
        &json!({"rooms_told": package(&door).0["rooms_told"]}),
    );
    fleet.post(ROOM, "@Head 6 comes after the export");
    fleet.receive(&a);
    fleet.observe(&a, BOX_A, 41);
    fleet.receive(&b);
    fleet.observe(&b, BOX_A, 41);
    assert_eq!(waiting(&b), 0);

    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    // The claim can change hands before the cut is installed.
    fleet.observe(&b, BOX_B, 42);
    fleet.post(ROOM, "@Head 7 comes before the takeover");
    fleet.receive(&b);
    fleet.observe(&b, BOX_B, 42);
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    release(&a, &door, CUT, BOX_B).await;
    fleet.receive(&a);
    fleet.observe(&a, BOX_B, 42);
    assert_eq!(waiting(&a), 0, "the old computer tells the head nothing");

    assert_eq!(
        fleet.observe_and_hear(&b, BOX_B, 42),
        [
            "3 is ordinary and lost",
            "@Head 1 waits in the inbox",
            "@Head 2 waits in the fan-out",
            "@Head 4 comes after the lost one",
            "@Head 5 comes during the freeze",
            "@Head 6 comes after the export",
            "@Head 7 comes before the takeover",
        ]
    );
    fleet.post(ROOM, "@Head 8 comes after the takeover");
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_B, 42);
    assert_eq!(
        fleet.observe_and_hear(&b, BOX_B, 42),
        ["@Head 8 comes after the takeover"]
    );
    assert!(fleet.observe_and_hear(&b, BOX_B, 42).is_empty());
    assert_eq!((waiting(&a), waiting(&b)), (0, 0));
}

#[tokio::test]
async fn a_head_that_comes_back_goes_on_where_it_stopped_elsewhere() {
    let (mut fleet, a, b) = Fleet::new();
    fleet.create(ROOM, RoomKind::Channel);
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    fleet.observe(&b, BOX_A, 41);
    fleet.post(ROOM, "@Head 1 is told on A");
    fleet.receive(&a);
    fleet.receive(&b);
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 41),
        ["@Head 1 is told on A"]
    );
    // It leaves with this one still approved on A.
    fleet.post(ROOM, "@Head 2 is told on B");
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    fleet.observe(&b, BOX_A, 41);

    let (_, door) = export(&a, CUT).await;
    let on_b = Receiver::new(&b);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &on_b, op, CUT).await.unwrap();
    }
    release(&a, &door, CUT, BOX_B).await;
    fleet.observe(&a, BOX_B, 42);
    assert_eq!(
        fleet.observe_and_hear(&b, BOX_B, 42),
        ["@Head 2 is told on B"]
    );

    // A falls behind. It gets neither this room nor these posts until the head
    // is back.
    fleet.create(OTHER_ROOM, RoomKind::Channel);
    fleet.post(OTHER_ROOM, "@Head 3 is told on B in a new room");
    fleet.post(ROOM, "@Head 4 is told on B");
    fleet.receive(&b);
    assert_eq!(
        fleet.observe_and_hear(&b, BOX_B, 42),
        ["@Head 3 is told on B in a new room", "@Head 4 is told on B"]
    );
    fleet.post(OTHER_ROOM, "@Head 5 is told on A in the new room");
    fleet.post(ROOM, "@Head 6 is told on A");
    fleet.receive(&b);
    fleet.observe(&b, BOX_B, 42);

    let (_, back) = export(&b, OTHER_CUT).await;
    let on_a = Receiver::new(&a);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&a, &back, &on_a, op, OTHER_CUT).await.unwrap();
    }
    release(&b, &back, OTHER_CUT, BOX_A).await;
    fleet.observe(&b, BOX_A, 43);
    assert!(fleet.observe_and_hear(&a, BOX_A, 43).is_empty());
    assert!(fleet
        .receive(&a)
        .iter()
        .all(|intake| *intake == HubIntake::Applied));
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 43),
        [
            "@Head 5 is told on A in the new room",
            "@Head 6 is told on A"
        ]
    );
    assert!(fleet.observe_and_hear(&a, BOX_A, 43).is_empty());
    assert_eq!((waiting(&a), waiting(&b)), (0, 0));
}

#[tokio::test]
async fn a_round_trip_requeues_only_the_shared_room_post_that_was_not_told() {
    let (mut fleet, a, b) = Fleet::new();
    fleet.create(ROOM, RoomKind::Channel);
    fleet.post(ROOM, "@Head was told on A");
    fleet.receive(&a);
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 41),
        ["@Head was told on A"]
    );
    fleet.post(ROOM, "@Head still waits on A");
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    assert_eq!(waiting(&a), 1);

    let (_, out) = export(&a, CUT).await;
    let on_b = Receiver::new(&b);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &out, &on_b, op, CUT).await.unwrap();
    }
    release(&a, &out, CUT, BOX_B).await;
    fleet.observe(&a, BOX_B, 42);
    fleet.observe(&b, BOX_B, 42);
    fleet.observe(&b, BOX_B, 42);
    assert_eq!(waiting(&b), 1);

    let (_, back) = export(&b, OTHER_CUT).await;
    let on_a = Receiver::new(&a);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&a, &back, &on_a, op, OTHER_CUT).await.unwrap();
    }
    release(&b, &back, OTHER_CUT, BOX_A).await;
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 43),
        ["@Head still waits on A"]
    );
    let landed_receipts: i64 = a
        .conn()
        .query_row(
            "SELECT count(*) FROM inbox_receipt r JOIN inbox_item i USING(item_id)
         WHERE i.target_id='head' AND i.family='room_post' AND i.state='landed'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(landed_receipts, 2);
    assert!(fleet.observe_and_hear(&a, BOX_A, 43).is_empty());
}

#[tokio::test]
async fn an_aborted_move_leaves_every_shared_room_post_to_the_old_computer() {
    let (mut fleet, a, b) = Fleet::new();
    fleet.create(ROOM, RoomKind::Channel);
    fleet.post(ROOM, "@Head 1 comes before the freeze");
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    fleet.post(ROOM, "@Head 2 comes during the freeze");
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    receive(&b, &door, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    step(&a, &door, "agent_data.abort", CUT).await;
    fleet.observe(&b, BOX_A, 41);
    assert_eq!(waiting(&b), 0);
    assert_eq!(
        fleet.observe_and_hear(&a, BOX_A, 41),
        [
            "@Head 1 comes before the freeze",
            "@Head 2 comes during the freeze"
        ]
    );
}

/// A cut from before the numbers existed can't say what the head was told, and
/// one from a replaced hub counts differently. The new computer then tells the
/// head only what is posted from the takeover on.
#[tokio::test]
async fn a_cut_without_usable_room_numbers_starts_at_the_newest_post() {
    for replaced_hub in [false, true] {
        cut_without_usable_room_numbers(replaced_hub).await;
    }
}

async fn cut_without_usable_room_numbers(replaced_hub: bool) {
    let (mut fleet, a, b) = Fleet::new();
    fleet.create(ROOM, RoomKind::Channel);
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    fleet.observe(&b, BOX_A, 41);
    fleet.post(ROOM, "@Head before the takeover");
    fleet.receive(&a);
    fleet.receive(&b);
    if replaced_hub {
        a.sql("UPDATE room_hub_store SET seeded_hub_id='another-hub'");
    } else {
        a.freeze_in("prefrontal-agent/2");
    }
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.rooms_told.is_some(), replaced_hub);
    let receiver = Receiver::new(&b);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &receiver, op, CUT).await.unwrap();
    }
    assert!(fleet.observe_and_hear(&b, BOX_B, 42).is_empty());
    fleet.post(ROOM, "@Head after the takeover");
    fleet.receive(&b);
    assert_eq!(
        fleet.observe_and_hear(&b, BOX_B, 42),
        ["@Head after the takeover"]
    );
}

#[tokio::test]
async fn a_meeting_cancelled_after_export_reaches_the_holder_after_move_or_abort() {
    for (abort, deliver_start) in [(false, false), (false, true), (true, false)] {
        meeting_cancelled_after_export(abort, deliver_start).await;
    }
}

async fn meeting_cancelled_after_export(abort: bool, deliver_start: bool) {
    let (mut fleet, a, b) = Fleet::new();
    fleet.create(ROOM, RoomKind::Meeting);
    fleet.receive(&a);
    fleet.receive(&b);
    fleet.observe(&a, BOX_A, 41);
    let starting = a
        .store
        .inbox_insert(
            &InboxContext::core("room_lifecycle", Attention::Wake).with_source(
                json!({"room_id": ROOM, "agent_id": AGENT,
                    "room_fold": {"room_id": ROOM, "agent_id": AGENT, "generation": 1}}),
                false,
            ),
            &InboxTarget::Head(AGENT.into()),
            &Notice::new(
                "meeting-starts",
                Content::text("the meeting starts"),
                Attention::Wake,
            )
            .with_replace_key(format!("room_lifecycle:{ROOM}:{AGENT}")),
            &[],
            20,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.counts.get("inbox_item"), Some(&1));

    let past_its_deadline = fleet.now() + 86_400_000;
    let staged = fleet
        .sender
        .store
        .hub_room_stage_deadlines(past_its_deadline)
        .unwrap();
    assert_eq!(staged, 1);
    fleet.publish();
    assert_eq!(fleet.receive(&a), [HubIntake::Applied]);
    assert_eq!(fleet.receive(&b), [HubIntake::Applied]);
    let notices = |rig: &Rig| -> Vec<String> {
        rig.conn()
            .prepare("SELECT notice_json FROM inbox_item WHERE target_id='head' AND family='room_lifecycle' AND state='pending' ORDER BY insert_seq")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    let frozen = notices(&a);
    assert_eq!(frozen.len(), 2, "an abort would tell both");
    assert!(frozen.iter().any(|n| n.contains("cancelled")));
    assert!(notices(&b).is_empty());

    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    if abort {
        receive(&b, &door, &receiver, "agent_data.abort", CUT)
            .await
            .unwrap();
        step(&a, &door, "agent_data.abort", CUT).await;
        fleet.observe(&a, BOX_A, 41);
        fleet.observe(&b, BOX_A, 41);
        assert_eq!(
            notices(&a)
                .iter()
                .filter(|n| n.contains("cancelled"))
                .count(),
            1
        );
        assert!(notices(&b).is_empty());
        return;
    }
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    release(&a, &door, CUT, BOX_B).await;
    assert!(notices(&a).is_empty());
    if deliver_start {
        fleet.hear_family(&b, "room_lifecycle");
        assert!(notices(&b).is_empty());
    }
    fleet.observe(&b, BOX_B, 42);
    fleet.observe(&b, BOX_B, 42);
    let moved = notices(&b);
    assert_eq!(moved.len(), 1);
    assert!(moved[0].contains("cancelled"), "{}", moved[0]);
    let starting_state: String = b
        .conn()
        .query_row(
            "SELECT state FROM inbox_item WHERE item_id=?1",
            [&starting],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        starting_state,
        if deliver_start { "landed" } else { "retired" }
    );
}
