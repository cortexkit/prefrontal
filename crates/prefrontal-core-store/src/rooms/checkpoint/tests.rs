use super::*;

fn fixture(mode: RoomKind) -> (AlfonsoCoreStore, std::path::PathBuf, RoomIdentity) {
    let (store, path) = super::super::tests::presence_test_store("room-checkpoint");
    let chair = RoomIdentity::new("opencode", "checkpoint-chair");
    let mut input = CreateRoomInput::meeting("checkpoint", Vec::new());
    input.room_id = Some("rm_checkpoint".into());
    input.now = Some(1_000);
    input.min_quorum = Some(1);
    crate::bus_outbox::set_test_thread_room_caller(&chair);
    store.create_room(&chair, &input).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE rooms SET mode = ?1, state = 'active' WHERE room_id = 'rm_checkpoint'",
                [mode.as_str()],
            )?;
            Ok(())
        })
        .unwrap();
    store.evict_cached_room_snapshot("rm_checkpoint");
    (store, path, chair)
}

fn append(store: &AlfonsoCoreStore, chair: &RoomIdentity, kind: RoomEventKind, body: Value) {
    store
        .with_conn(|c| {
            append_event(
                c,
                "rm_checkpoint",
                kind,
                RoomEventAuthor::member(chair),
                body,
                2_000,
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn checkpoint_plus_tail_equals_full_fold_at_every_event_boundary() {
    for mode in [RoomKind::Meeting, RoomKind::Channel, RoomKind::Board] {
        let (store, path, chair) = fixture(mode);
        let target = target_json(&chair);
        let cases = vec![
            (RoomEventKind::Invite, json!({})),
            (RoomEventKind::Rsvp, json!({"rsvp":"yes"})),
            (RoomEventKind::Joined, json!({})),
            (RoomEventKind::Starting, json!({})),
            (RoomEventKind::Post, json!({"text":"before start"})),
            (RoomEventKind::Signal, json!({"kind":"REQUEST_STAGE"})),
            (RoomEventKind::MeetingStarted, json!({})),
            (RoomEventKind::Enter, json!({})),
            (RoomEventKind::Post, json!({"text":"anchor"})),
            (RoomEventKind::Signal, json!({"kind":"ACK","note":"seen"})),
            (RoomEventKind::Signal, json!({"kind":"ACK_AGREE"})),
            (RoomEventKind::Signal, json!({"kind":"ACK_DISAGREE"})),
            (RoomEventKind::Signal, json!({"kind":"ACK_ABSTAIN"})),
            (RoomEventKind::Signal, json!({"kind":"REQUEST_STAGE"})),
            (RoomEventKind::Signal, json!({"kind":"RAISE_WITHDRAW"})),
            (RoomEventKind::Signal, json!({"kind":"REQUEST_STAGE"})),
            (RoomEventKind::StageGrant, json!({"target":target})),
            (RoomEventKind::StageRelease, json!({})),
            (RoomEventKind::StageGrant, json!({"target":target})),
            (RoomEventKind::AgendaAdvance, json!({"index":1})),
            (
                RoomEventKind::PollOpen,
                json!({"pollId":"p","question":"Go?","options":["yes","no"]}),
            ),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"p","option":"yes"}),
            ),
            (RoomEventKind::PollVote, json!({"pollId":"p","option":"no"})),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"p","option":"bad"}),
            ),
            (RoomEventKind::PollClose, json!({"pollId":"wrong"})),
            (RoomEventKind::PollClose, json!({"pollId":"p"})),
            (
                RoomEventKind::BlockPost,
                json!({"blockId":"b","rev":1,"text":"first"}),
            ),
            (
                RoomEventKind::BlockPost,
                json!({"blockId":"b","rev":2,"text":"edit","retired":true}),
            ),
            (RoomEventKind::SeatFailed, json!({})),
            (RoomEventKind::Leave, json!({})),
            (
                RoomEventKind::Enter,
                json!({"memberKey":{"agent_id":"durable"}}),
            ),
            (
                RoomEventKind::Leave,
                json!({"memberKey":{"agent_id":"durable"}}),
            ),
            (RoomEventKind::Signal, json!({"kind":"REQUEST_STAGE"})),
            (RoomEventKind::Minutes, json!({"summary":"draft"})),
            (
                RoomEventKind::Adjourn,
                json!({"minutes":{"summary":"done","decisions":[],"actionItems":[]}}),
            ),
            (RoomEventKind::Post, json!({"text":"after adjourn"})),
            (RoomEventKind::Cancelled, json!({})),
        ];
        for (kind, body) in cases {
            append(&store, &chair, kind, body);
        }
        store
            .with_read(|c| {
                let events = load_events(c, "rm_checkpoint")?;
                let members = load_members(c, "rm_checkpoint")?;
                let mut room = require_room(c, "rm_checkpoint")?;
                // Every possible prefix/tail split, including a checkpoint with votes,
                // an outstanding hand raise, a released stage lease, or adjournment minutes.
                for end in 0..=events.len() {
                    room.state = if events[..end]
                        .iter()
                        .any(|e| e.kind == RoomEventKind::Adjourn)
                    {
                        RoomState::Adjourned
                    } else {
                        RoomState::Active
                    };
                    let full =
                        snapshot_from_records(c, room.clone(), members.clone(), &events[..end])?;
                    for split in 0..=end {
                        let mut checkpoint = Checkpoint::new(c, &room, &members)?;
                        checkpoint.advance(c, &events[..split])?;
                        let bytes = serde_json::to_vec(&checkpoint).unwrap();
                        let mut checkpoint: Checkpoint = serde_json::from_slice(&bytes).unwrap();
                        checkpoint.advance(c, &events[split..end])?;
                        assert_eq!(
                            checkpoint.snapshot(room.clone(), members.clone()),
                            full,
                            "{mode:?} split={split} end={end}"
                        );
                    }
                }
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_file(path).unwrap();
    }
}

#[test]
fn cold_get_room_uses_durable_checkpoint_and_only_decodes_tail() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    for i in 0..30 {
        append(&store, &chair, RoomEventKind::Post, json!({"text":i}));
    }
    let initial = store.get_room("rm_checkpoint").unwrap().unwrap();
    drop(store);
    let descriptor = crate::dev_descriptor("room-checkpoint", path.to_string_lossy().to_string());
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    append(&store, &chair, RoomEventKind::Signal, json!({"kind":"ACK"}));
    store.reset_room_event_rows_read();
    let actual = store.get_room("rm_checkpoint").unwrap().unwrap();
    assert_eq!(
        store.room_event_rows_read(),
        1,
        "cold read must decode only the tail, not the checkpoint prefix"
    );
    assert_eq!(actual.head_seq, initial.head_seq + 1);
    assert_eq!(
        actual,
        store.with_read(|c| snapshot(c, "rm_checkpoint")).unwrap()
    );
    store
        .with_read(|c| {
            let saved: i64 = c.query_row(
                "SELECT head_seq FROM room_snapshot_checkpoints WHERE room_id = 'rm_checkpoint'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(
                saved, initial.head_seq,
                "reads inside an hour must not rewrite checkpoints"
            );
            Ok(())
        })
        .unwrap();
    store
        .with_conn(|c| {
            c.execute("UPDATE room_snapshot_checkpoints SET updated_at = 0", [])?;
            Ok(())
        })
        .unwrap();
    store.evict_cached_room_snapshot("rm_checkpoint");
    store.get_room("rm_checkpoint").unwrap();
    store
        .with_read(|c| {
            let saved: i64 = c.query_row(
                "SELECT head_seq FROM room_snapshot_checkpoints WHERE room_id = 'rm_checkpoint'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(
                saved, actual.head_seq,
                "an aged checkpoint advances on the next cold read"
            );
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn checkpoint_version_corruption_and_identity_changes_fall_back_to_full_fold() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    append(&store, &chair, RoomEventKind::Enter, json!({}));
    append(&store, &chair, RoomEventKind::Signal, json!({"kind":"ACK"}));
    let full = store.get_room("rm_checkpoint").unwrap().unwrap();
    for sql in [
        "UPDATE room_snapshot_checkpoints SET fold_version = -1",
        "UPDATE room_snapshot_checkpoints SET payload = 'invalid'",
        "UPDATE room_snapshot_checkpoints SET head_seq = head_seq + 100",
        "UPDATE room_members SET agent_id = 'new-durable-key', member_key = 'agent:15:new-durable-key' WHERE room_id = 'rm_checkpoint'",
    ] {
        store.with_conn(|c| c.execute_batch(sql)).unwrap();
        store.evict_cached_room_snapshot("rm_checkpoint");
        store.reset_room_event_rows_read();
        let actual = store.get_room("rm_checkpoint").unwrap().unwrap();
        assert_eq!(
            store.room_event_rows_read(),
            full.head_seq as usize,
            "{sql}"
        );
        assert_eq!(
            actual,
            store.with_read(|c| snapshot(c, "rm_checkpoint")).unwrap(),
            "{sql}"
        );
    }
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn checkpoint_rebuilds_when_historical_author_alias_changes_without_member_changes() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    store.with_conn(|c| {
        c.execute("UPDATE room_members SET agent_id = 'durable-chair', member_key = 'agent:13:durable-chair' WHERE room_id = 'rm_checkpoint'", [])?;
        Ok(())
    }).unwrap();
    let historical = RoomIdentity::new("legacy", &chair.session_id);
    append(&store, &historical, RoomEventKind::Enter, json!({}));
    append(
        &store,
        &historical,
        RoomEventKind::Signal,
        json!({"kind":"ACK"}),
    );
    let before = store.get_room("rm_checkpoint").unwrap().unwrap();
    assert!(before.board.contains_key(&historical));
    store.with_conn(|c| {
        c.execute("INSERT INTO room_residence_alias(harness, session_id, agent_id) VALUES (?1, ?2, 'durable-chair')", params![historical.harness, historical.session_id])?;
        Ok(())
    }).unwrap();
    store.evict_cached_room_snapshot("rm_checkpoint");
    store.reset_room_event_rows_read();
    let after = store.get_room("rm_checkpoint").unwrap().unwrap();
    assert_eq!(store.room_event_rows_read(), before.head_seq as usize);
    assert!(after.board.contains_key(&chair));
    assert!(!after.board.contains_key(&historical));
    assert_eq!(
        after,
        store.with_read(|c| snapshot(c, "rm_checkpoint")).unwrap()
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}
