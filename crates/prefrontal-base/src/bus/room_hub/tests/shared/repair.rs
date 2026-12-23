use super::*;
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::room_hub::{
    HubRepairDisposition, HubRoomRepairJob, HubWriteReply, HubWriteState,
};

const ROOM: &str = "rm_repair";

#[tokio::test]
async fn gap_rejects_the_published_pending_write_it_skipped() {
    let _clock = prefrontal_core_store::InjectedClock::set(100_000);
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "gap-pending");
    let store = db.open(BOX);
    let fleet = Fleet::new();
    channel(&store, ROOM, None, vec![]);
    fleet.drain(&store).await;
    fleet.receive_new(&store).await;
    assert_eq!(db.mode(ROOM), "hub");

    let mut input = post_input("post lost before intake", 100_001);
    input.send_id = Some("lost-post-send".into());
    let post = || {
        store
            .admit_room_post(ROOM, &chair(), &input, false, None, &[])
            .unwrap()
    };
    let lost = pending_id(post());
    let next = pending_id(post_at_fence(&store, ROOM, "surviving frame", 100_002));
    assert!(fleet.publish(&store).await.unwrap());
    assert!(fleet.publish(&store).await.unwrap());
    let lost_msg = hub_room_message_id(&lost);
    fleet
        .hub
        .frames
        .lock()
        .unwrap()
        .retain(|(id, _)| id != &lost_msg);
    assert_eq!(fleet.receive_new(&store).await, [HubIntake::Gapped]);
    assert_eq!(db.mode(ROOM), "gapped");

    let pending = store.room_pending_writes(ROOM, &chair()).unwrap();
    let lost_pending = pending.iter().find(|row| row.event_id == lost).unwrap();
    assert_eq!(lost_pending.state, HubWriteState::Rejected);
    assert!(lost_pending
        .reason
        .as_ref()
        .is_some_and(|reason| !reason.is_empty()));
    // The hub stored the frame after the gap, so the fault settles that write
    // as sent and drops its pending row; only the skipped write is rejected.
    assert!(pending.iter().all(|row| row.event_id != next));
    let RoomPostAdmission::Echoed(reply) = post() else {
        panic!("a retry must recover the rejection");
    };
    assert_eq!(reply.event_id, lost);
    assert_eq!(reply.state, HubWriteState::Rejected);
    assert_eq!(reply.reason, lost_pending.reason);
}

/// A room whose post with `send_id` was published, but whose acknowledgement
/// never arrived, and which then faulted before the post's echo was applied.
struct LostAck {
    writer: AlfonsoCoreStore,
    fleet: Fleet,
    input: RoomPostInput,
    event_id: String,
    _clock: prefrontal_core_store::InjectedClock,
    _dir: tempfile::TempDir,
}

impl LostAck {
    /// The room is created on BOX. The writer is BOX itself, or a copy on
    /// REPLICA. Without `stored`, the publish never reached the hub.
    async fn new(writer_is_origin: bool, stored: bool) -> Self {
        let clock = prefrontal_core_store::InjectedClock::set(100_000);
        let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let origin_db = Database::new(&dir, "lost-ack-origin");
        let copy_db = Database::new(&dir, "lost-ack-copy");
        let origin = origin_db.open(BOX);
        let copy = copy_db.open(REPLICA);
        let fleet = Fleet::new();
        channel(&origin, ROOM, None, vec![]);
        fleet.drain(&origin).await;
        fleet.receive_new(&origin).await;
        fleet.receive_new(&copy).await;
        assert_eq!(copy_db.mode(ROOM), "hub");

        pending_id(post_at_fence(&origin, ROOM, "earlier frame", 100_001));
        assert!(fleet.publish(&origin).await.unwrap());
        let earlier = fleet.frames().pop().unwrap().1;
        let (writer, writer_db, reader) = if writer_is_origin {
            (origin, origin_db, copy)
        } else {
            (copy, copy_db, origin)
        };

        let mut input = post_input("post whose ack was lost", 103_001);
        input.send_id = Some("lost-ack-post".into());
        let event_id = pending_id(
            writer
                .admit_room_post(ROOM, &chair(), &input, false, None, &[])
                .unwrap(),
        );
        fleet.hub.lose_ack.store(true, Ordering::Relaxed);
        assert_eq!(
            fleet.publish(&writer).await.unwrap_err(),
            "lost publish ack"
        );
        if stored {
            // Every other computer applies the post.
            fleet.receive_new(&reader).await;
            assert!(transcript(&reader, ROOM)
                .iter()
                .any(|event| event.body["text"] == input.text));
        } else {
            let message = hub_room_message_id(&event_id);
            fleet
                .hub
                .frames
                .lock()
                .unwrap()
                .retain(|(id, _)| id != &message);
        }

        // The writer can't open the earlier frame, so the room faults before
        // the post's echo arrives.
        assert_eq!(
            writer
                .hub_room_intake(
                    &earlier,
                    &HubRoomOpen::OpenFailed {
                        room_id: ROOM.into()
                    },
                    103_002,
                )
                .unwrap(),
            HubIntake::Gapped
        );
        assert_eq!(writer_db.mode(ROOM), "gapped");
        Self {
            writer,
            fleet,
            input,
            event_id,
            _clock: clock,
            _dir: dir,
        }
    }

    /// Retry the post with its send id; the reply reports the write's state.
    fn retry(&self) -> HubWriteReply {
        let reply = match self
            .writer
            .admit_room_post(ROOM, &chair(), &self.input, false, None, &[])
            .unwrap()
        {
            RoomPostAdmission::Echoed(reply) => reply,
            RoomPostAdmission::Pending { event_id } => HubWriteReply {
                room_id: ROOM.into(),
                event_id,
                state: HubWriteState::Sending,
                reason: None,
            },
            other => panic!("a retry must refer to the same write, got {other:?}"),
        };
        assert_eq!(reply.event_id, self.event_id);
        reply
    }
}

#[tokio::test]
async fn room_fault_keeps_a_post_with_a_lost_ack_pending_until_a_kept_copy_reads_the_hub() {
    let lost = LostAck::new(true, true).await;
    // The hub may hold the post, so the fault must neither reject it nor
    // tell its sender to post it again.
    assert_eq!(lost.retry().state, HubWriteState::Sending);
    assert_eq!(
        lost.writer.hub_room_repair(ROOM, 103_003).unwrap(),
        HubRepairDisposition::KeptLocal
    );
    assert_eq!(lost.retry().state, HubWriteState::Sending);

    // A failed read of the hub settles nothing.
    lost.fleet.hub.fail_lookup.store(true, Ordering::Relaxed);
    settle_unknown_room_writes(&lost.writer, &lost.fleet.hub, 103_004)
        .await
        .unwrap();
    assert_eq!(lost.retry().state, HubWriteState::Sending);

    lost.fleet.hub.fail_lookup.store(false, Ordering::Relaxed);
    settle_unknown_room_writes(&lost.writer, &lost.fleet.hub, 103_005)
        .await
        .unwrap();
    assert_eq!(lost.retry().state, HubWriteState::Committed);
    let pending = lost.writer.room_pending_writes(ROOM, &chair()).unwrap();
    assert!(
        pending.iter().all(|write| write.event_id != lost.event_id),
        "{pending:?}"
    );
    assert!(lost.writer.hub_room_unknown_writes().unwrap().is_empty());
}

#[tokio::test]
async fn kept_copy_withdraws_a_post_with_a_lost_ack_only_after_the_hub_lacks_it() {
    let lost = LostAck::new(true, false).await;
    assert_eq!(lost.retry().state, HubWriteState::Sending);
    assert_eq!(
        lost.writer.hub_room_repair(ROOM, 103_003).unwrap(),
        HubRepairDisposition::KeptLocal
    );
    assert_eq!(lost.retry().state, HubWriteState::Sending);
    settle_unknown_room_writes(&lost.writer, &lost.fleet.hub, 103_004)
        .await
        .unwrap();
    let reply = lost.retry();
    assert_eq!(reply.state, HubWriteState::Rejected);
    assert_eq!(reply.reason.as_deref(), Some("gapped"));
}

#[tokio::test]
async fn rebuilt_copy_settles_a_post_with_a_lost_ack_from_its_replay() {
    for stored in [true, false] {
        let lost = LostAck::new(false, stored).await;
        assert_eq!(lost.retry().state, HubWriteState::Sending);
        assert_eq!(
            lost.writer.hub_room_repair(ROOM, 103_003).unwrap(),
            HubRepairDisposition::RebuildingCopy
        );
        // A copy being rebuilt leaves its writes to the replay.
        assert!(lost.writer.hub_room_unknown_writes().unwrap().is_empty());

        let job = lost.writer.hub_room_next_repair().unwrap().unwrap();
        let frames = lost.fleet.frames();
        for (_, frame) in &frames {
            replay(&lost.fleet, &lost.writer, &job, frame).await;
        }
        let head = frames.last().unwrap().1.stream_seq;
        assert!(lost
            .writer
            .hub_room_finish_repair(&job, head, 103_004)
            .unwrap());
        let reply = lost.retry();
        if stored {
            assert_eq!(reply.state, HubWriteState::Committed);
            assert!(transcript(&lost.writer, ROOM)
                .iter()
                .any(|event| event.body["text"] == lost.input.text));
        } else {
            assert_eq!(reply.state, HubWriteState::Rejected);
            assert_eq!(reply.reason.as_deref(), Some("gapped"));
        }
    }
}

fn damage(db: &Database, fault: &str) {
    db.sql
        .execute(
            "INSERT INTO room_hub_subject(room_id,subject,fault) VALUES (?1,?2,?3)
             ON CONFLICT(room_id) DO UPDATE SET fault=excluded.fault",
            params![ROOM, hub_room_subject(ROOM).unwrap(), fault],
        )
        .unwrap();
    db.sql
        .execute(
            "UPDATE rooms SET hub_mode=?2 WHERE room_id=?1",
            params![ROOM, fault],
        )
        .unwrap();
}

fn block_notice(db: &Database) {
    db.sql
        .execute_batch(
            "CREATE TRIGGER fail_repair_notice BEFORE INSERT ON user_notice
         BEGIN SELECT RAISE(ABORT,'interrupted before repair commit'); END",
        )
        .unwrap();
}

#[tokio::test]
async fn repair_owner_rolls_back_on_failure_then_keeps_history_local() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "repair-owner");
    let store = db.open(BOX);
    let fleet = Fleet::new();
    channel(&store, ROOM, None, vec![]);
    fleet.drain(&store).await;
    assert_eq!(fleet.receive_new(&store).await, [HubIntake::Applied]);
    let before = transcript(&store, ROOM);
    pending_id(post_at_fence(&store, ROOM, "unpublished post", 1_999));
    damage(&db, "collided");

    block_notice(&db);
    assert!(store.hub_room_repair(ROOM, 2_000).is_err());
    drop(store);
    let store = db.open(BOX);
    assert_eq!(db.mode(ROOM), "collided");
    assert!(store.hub_room_outbox_head(2_001).unwrap().is_some());
    db.sql
        .execute_batch("DROP TRIGGER fail_repair_notice")
        .unwrap();

    assert_eq!(
        store.hub_room_repair(ROOM, 2_002).unwrap(),
        HubRepairDisposition::KeptLocal
    );
    drop(store);
    let store = db.open(BOX);
    assert_eq!(db.mode(ROOM), "local");
    assert_eq!(transcript(&store, ROOM), before);
    assert!(store.hub_room_outbox_head(2_003).unwrap().is_none());
    assert!(!fleet.stage(&store).await);
    let delivery = HubRoomDelivery {
        stream_seq: 2,
        subject: hub_room_subject(ROOM).unwrap(),
        wire: vec![],
    };
    assert_eq!(
        store
            .hub_room_intake(
                &delivery,
                &HubRoomOpen::OpenFailed {
                    room_id: ROOM.into()
                },
                2_003
            )
            .unwrap(),
        HubIntake::Ignored
    );
    assert_eq!(db.mode(ROOM), "local");
    assert!(matches!(
        post_at_fence(&store, ROOM, "local after repair", 2_004),
        RoomPostAdmission::Committed(_)
    ));
    assert_eq!(
        db.count("SELECT count(*) FROM user_notice WHERE title LIKE '%rm_repair%'"),
        1
    );
}

#[tokio::test]
async fn repair_refuses_healthy_room_without_changing_its_history() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let db = Database::new(&dir, "repair-healthy");
    let store = db.open(BOX);
    channel(&store, ROOM, None, vec![]);
    let fleet = Fleet::new();
    fleet.drain(&store).await;
    assert_eq!(fleet.receive_new(&store).await, [HubIntake::Applied]);
    let before = transcript(&store, ROOM);
    assert_eq!(
        store.hub_room_repair(ROOM, 2_000).unwrap_err().code,
        "room_not_damaged"
    );
    assert_eq!(transcript(&store, ROOM), before);
    assert_eq!(db.count("SELECT count(*) FROM user_notice"), 0);
}

async fn replay(
    fleet: &Fleet,
    store: &AlfonsoCoreStore,
    job: &HubRoomRepairJob,
    delivery: &HubRoomDelivery,
) -> HubIntake {
    receive_repair_room_delivery(store, &fleet.vault, &fleet.codec, job, delivery, 100_000)
        .await
        .unwrap()
}

#[tokio::test]
async fn repair_copy_resumes_after_restart_and_fences_a_delivery_between_replay_and_handoff() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let owner_db = Database::new(&dir, "repair-copy-origin");
    let copy_db = Database::new(&dir, "repair-copy");
    let owner = owner_db.open(BOX);
    let copy = copy_db.open(REPLICA);
    let fleet = Fleet::new();
    channel(&owner, ROOM, None, vec![]);
    fleet.drain(&owner).await;
    assert_eq!(fleet.receive_new(&owner).await, [HubIntake::Applied]);
    pending_id(post_at_fence(&owner, ROOM, "post before the gap", 2_000));
    fleet.drain(&owner).await;
    assert_eq!(fleet.receive_new(&owner).await, [HubIntake::Applied]);
    fleet.receive_new(&copy).await;
    damage(&copy_db, "gapped");
    copy_db
        .sql
        .execute(
            "UPDATE room_events SET body_json='{}' WHERE room_id=?1",
            [ROOM],
        )
        .unwrap();
    copy_db
        .sql
        .execute_batch(
            "CREATE TRIGGER fail_repair_job BEFORE INSERT ON room_hub_repair
         BEGIN SELECT RAISE(ABORT,'interrupted after deleting copy'); END",
        )
        .unwrap();
    assert!(copy.hub_room_repair(ROOM, 2_999).is_err());
    drop(copy);
    let copy = copy_db.open(REPLICA);
    assert_eq!(copy_db.mode(ROOM), "gapped");
    assert!(copy_db.count("SELECT count(*) FROM room_events") > 0);
    assert!(copy.hub_room_next_repair().unwrap().is_none());
    copy_db
        .sql
        .execute_batch("DROP TRIGGER fail_repair_job")
        .unwrap();
    assert_eq!(
        copy.hub_room_repair(ROOM, 3_000).unwrap(),
        HubRepairDisposition::RebuildingCopy
    );
    assert_eq!(copy_db.count("SELECT count(*) FROM room_events"), 0);
    assert_eq!(copy_db.count("SELECT count(*) FROM room_members"), 0);
    assert_eq!(
        copy_db.count("SELECT count(*) FROM room_operator_read_position"),
        0
    );
    let job = copy.hub_room_next_repair().unwrap().unwrap();
    let original_frames = fleet.frames();
    let old_head = original_frames.last().unwrap().1.stream_seq;
    assert_eq!(
        replay(&fleet, &copy, &job, &original_frames[0].1).await,
        HubIntake::Applied
    );
    drop(copy);
    let copy = copy_db.open(REPLICA);
    let job = copy.hub_room_next_repair().unwrap().unwrap();
    assert_eq!(job.received_through, original_frames[0].1.stream_seq);
    assert_eq!(
        replay(&fleet, &copy, &job, &original_frames[0].1).await,
        HubIntake::Ignored
    );
    for (_, frame) in original_frames.iter().skip(1) {
        assert_eq!(replay(&fleet, &copy, &job, frame).await, HubIntake::Applied);
    }
    let read_input = prefrontal_core::rooms::ReadRoomInput {
        since_seq: 0,
        limit: None,
    };
    let rebuilt = copy
        .read_room_for_app(ROOM, &chair(), &read_input, false)
        .unwrap();
    assert_eq!(
        rebuilt.hub_fault,
        Some(prefrontal_core::rooms::RoomHubFault::Gapped)
    );
    assert!(!rebuilt.permissions.can_post);
    assert_eq!(
        copy.list_rooms_for_user(None).unwrap()[0].hub_fault,
        rebuilt.hub_fault
    );

    // Publish after replay has caught up to the observed head but before handoff.
    pending_id(post_at_fence(
        &owner,
        ROOM,
        "between replay and handoff",
        4_000,
    ));
    assert!(fleet.publish(&owner).await.unwrap());
    let (_, intervening) = fleet.frames().pop().unwrap();
    assert_eq!(fleet.receive_new(&copy).await, vec![HubIntake::Ignored]);
    assert!(!copy.hub_room_finish_repair(&job, old_head, 5_000).unwrap());
    assert_eq!(
        replay(&fleet, &copy, &job, &intervening).await,
        HubIntake::Applied
    );
    assert_eq!(
        replay(&fleet, &copy, &job, &intervening).await,
        HubIntake::Ignored
    );

    block_notice(&copy_db);
    assert!(copy.hub_room_finish_repair(&job, old_head, 5_001).is_err());
    drop(copy);
    let copy = copy_db.open(REPLICA);
    let job = copy.hub_room_next_repair().unwrap().unwrap();
    copy_db
        .sql
        .execute_batch("DROP TRIGGER fail_repair_notice")
        .unwrap();
    assert!(copy.hub_room_finish_repair(&job, old_head, 5_002).unwrap());
    assert!(copy.hub_room_next_repair().unwrap().is_none());
    assert!(copy.list_rooms_for_user(None).unwrap()[0]
        .hub_fault
        .is_none());
    assert!(copy
        .read_room_for_app(ROOM, &chair(), &read_input, false)
        .unwrap()
        .hub_fault
        .is_none());
    assert_eq!(
        replay(&fleet, &copy, &job, &intervening).await,
        HubIntake::Ignored
    );
    fleet.receive_new(&owner).await;
    assert_eq!(transcript(&copy, ROOM), transcript(&owner, ROOM));
    assert_eq!(
        copy_db.count("SELECT count(*) FROM user_notice WHERE title LIKE '%rm_repair%'"),
        1
    );
}
