use super::*;
use prefrontal_core::rooms::{store::RoomStore, RoomEventAuthor, RoomEventKind, RoomEventRecord};
use prefrontal_core_store::room_hub::HubRoomSnapshot;
use rusqlite::Connection;

pub(super) fn notice_count(conn: &Connection) -> u64 {
    conn.query_row(
        "SELECT count(*) FROM user_notice WHERE sender_kind='module' AND sender_id='prefrontal'",
        [],
        |row| Ok(u64::try_from(row.get::<_, i64>(0)?).unwrap()),
    )
    .unwrap()
}

pub(super) fn received_through(conn: &Connection, room: &str) -> u64 {
    conn.query_row(
        "SELECT received_through FROM room_hub_subject WHERE room_id=?1",
        [room],
        |row| Ok(u64::try_from(row.get::<_, i64>(0)?).unwrap()),
    )
    .unwrap()
}

pub(super) fn fault(conn: &Connection, room: &str) -> Option<String> {
    conn.query_row(
        "SELECT fault FROM room_hub_subject WHERE room_id=?1",
        [room],
        |row| row.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn hub_refuses_late_create_after_another_message_and_cold_replay_creates_once() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let open = |name: &str| {
        let desc = prefrontal_core_store::dev_descriptor(
            name,
            dir.path().join(format!("{name}.db")).display().to_string(),
        );
        prefrontal_core_store::open_migrated_for_tests(&desc).unwrap()
    };
    let sender = open("sender");
    sender.adopt_daemon_machine_id(BOX, 1).unwrap();
    let codec = RoomHubCodec::default();
    let vault = Vault::new();
    let hub = FakeHub::default();
    let record = create("hub-born");
    for record in [&record, &post("hub-born")] {
        sender.hub_room_enqueue(record).unwrap();
        assert!(publish_room_head(&sender, &hub, &vault, &codec, 2_000)
            .await
            .unwrap());
    }

    let retry = open("retry-without-receipt");
    retry.adopt_daemon_machine_id(BOX, 1).unwrap();
    retry.hub_room_enqueue(&record).unwrap();
    // Force JetStream's expected-last-subject-sequence publish check to arbitrate a stale read.
    hub.hide_next_head.store(true, Ordering::Relaxed);
    assert!(publish_room_head(&retry, &hub, &vault, &codec, 3_000)
        .await
        .unwrap());
    assert_eq!(hub.conflicts.load(Ordering::Relaxed), 1);
    assert!(retry.hub_room_outbox_head(3_001).unwrap().is_none());

    let frames = hub.frames.into_inner().unwrap();
    assert_eq!(frames.len(), 2);
    let replica = open("cold");
    for (_, incoming) in frames {
        assert_eq!(
            receive_room_delivery(&replica, &vault, &codec, &incoming, 4_000)
                .await
                .unwrap(),
            HubIntake::Applied
        );
    }
    assert_eq!(replica.get_room("hub-born").unwrap().unwrap().head_seq, 2);
    assert_eq!(
        replica
            .hub_room_receipt_seq("hub-born", &record.event_id)
            .unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn trim_gaps_cold_and_lagging_replicas_but_not_one_that_received_the_evicted_frame() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let open = |name: &str| {
        let path = dir.path().join(format!("{name}.db"));
        let desc = prefrontal_core_store::dev_descriptor(name, path.display().to_string());
        (
            prefrontal_core_store::open_migrated_for_tests(&desc).unwrap(),
            Connection::open(path).unwrap(),
        )
    };
    let (sender, _) = open("trim-sender");
    sender.adopt_daemon_machine_id(BOX, 1).unwrap();
    let (caught_up, caught_up_conn) = open("caught-up");
    let (lagging, lagging_conn) = open("lagging");
    let (cold, cold_conn) = open("cold");
    let room = "trimmed";
    let codec = RoomHubCodec::default();
    let vault = Vault::new();
    let hub = FakeHub::default();
    let mut later = post(room);
    later.event_id = hub_room_event_id(room, BOX, "l", "3");
    later.created_at = 20_000;
    for record in [create(room), post(room), later.clone()] {
        sender.hub_room_enqueue(&record).unwrap();
        assert!(publish_room_head(&sender, &hub, &vault, &codec, 30_000)
            .await
            .unwrap());
    }
    let (creation, first_post) = {
        let frames = hub.frames.lock().unwrap();
        (frames[0].1.clone(), frames[1].1.clone())
    };
    for (store, incoming) in [
        (&caught_up, &creation),
        (&caught_up, &first_post),
        (&lagging, &creation),
    ] {
        assert_eq!(
            receive_room_delivery(store, &vault, &codec, incoming, 31_000)
                .await
                .unwrap(),
            HubIntake::Applied
        );
    }
    let retained = {
        let mut frames = hub.frames.lock().unwrap();
        frames.drain(..2);
        frames[0].1.clone()
    };
    for (store, conn, expected) in [
        (&caught_up, &caught_up_conn, HubIntake::Applied),
        (&lagging, &lagging_conn, HubIntake::Gapped),
        (&cold, &cold_conn, HubIntake::Gapped),
    ] {
        assert_eq!(
            receive_room_delivery(store, &vault, &codec, &retained, 32_000)
                .await
                .unwrap(),
            expected
        );
        assert_eq!(received_through(conn, room), 3);
        assert_eq!(notice_count(conn), u64::from(expected == HubIntake::Gapped));
        assert_eq!(
            store.get_room(room).unwrap().map(|snap| snap.head_seq),
            (expected == HubIntake::Applied).then_some(3)
        );
    }
    assert!(lagging
        .list_rooms_for_member(&RoomIdentity::new("pi", "chair"))
        .unwrap()
        .is_empty());
    let visible = lagging.list_rooms_for_user(None).unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].room.room_id, room);
    assert_eq!(
        visible[0].hub_fault,
        Some(prefrontal_core::rooms::RoomHubFault::Gapped)
    );
    assert!(
        cold.list_rooms_for_user(None).unwrap().is_empty(),
        "there is no local copy to show"
    );

    later.event_id = hub_room_event_id(room, BOX, "l", "4");
    let next = frame(&codec, &vault, &later, 4, 3).await;
    assert_eq!(
        receive_room_delivery(&cold, &vault, &codec, &next, 33_000)
            .await
            .unwrap(),
        HubIntake::Ignored
    );
    assert_eq!(notice_count(&cold_conn), 1);
}

#[tokio::test]
async fn local_damage_holds_across_restart_and_deleting_its_notice_does_not_realert() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("damaged.db");
    let desc = prefrontal_core_store::dev_descriptor("damaged", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let conn = Connection::open(path).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let room = "room.with damage";
    let create = frame(&codec, &vault, &create(room), 1, 0).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &create, 1)
            .await
            .unwrap(),
        HubIntake::Applied
    );
    let mut damaged = frame(&codec, &vault, &post(room), 2, 1).await;
    let mut wire: serde_json::Value = serde_json::from_slice(&damaged.wire).unwrap();
    wire["nonce"] = serde_json::Value::Null;
    damaged.wire = serde_json::to_vec(&wire).unwrap();
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &damaged, 2)
            .await
            .unwrap(),
        HubIntake::Held
    );
    let mut next = post(room);
    next.event_id = hub_room_event_id(room, BOX, "l", "3");
    let next = frame(&codec, &vault, &next, 3, 2).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &next, 3)
            .await
            .unwrap(),
        HubIntake::Queued
    );
    assert_eq!(store.get_room(room).unwrap().unwrap().head_seq, 1);
    assert_eq!(store.hub_room_checkpoint().unwrap(), 3);
    assert_eq!(notice_count(&conn), 1);

    drop(store);
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let mut failed = HashMap::new();
    retry_room_queues(&store, &vault, &codec, &mut failed)
        .await
        .unwrap();
    assert_eq!(notice_count(&conn), 1);
    conn.execute(
        "DELETE FROM user_notice WHERE sender_kind='module' AND sender_id='prefrontal'",
        [],
    )
    .unwrap();
    retry_room_queues(&store, &vault, &codec, &mut failed)
        .await
        .unwrap();
    assert_eq!(notice_count(&conn), 0);
    assert_eq!(store.get_room(room).unwrap().unwrap().head_seq, 1);
    assert!(store.hub_room_release_held(room, 4).unwrap());
    assert!(!store.hub_room_release_held(room, 5).unwrap());
    assert_eq!(fault(&conn, room).as_deref(), Some("gapped"));
    assert_eq!(notice_count(&conn), 1);
    assert!(store.get_room(room).unwrap().is_none());
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
}

#[tokio::test]
async fn releasing_stuck_room_heads_returns_retry_memory_to_baseline() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let desc = prefrontal_core_store::dev_descriptor(
        "retired-queue-heads",
        dir.path().join("rooms.db").display().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let mut failed = HashMap::new();

    for cycle in 0..16 {
        let room = format!("room-{cycle}");
        let seq = cycle * 2 + 1;
        let seed = frame(&codec, &vault, &create(&room), seq, 0).await;
        receive_room_delivery(&store, &vault, &codec, &seed, 1)
            .await
            .unwrap();
        let delivery = frame(&codec, &vault, &post(&room), seq + 1, seq).await;
        let opened = codec.open(&vault, &delivery).await;
        assert_eq!(
            store.hub_room_hold_stuck(&delivery, &opened, 2).unwrap(),
            HubIntake::Held
        );
        // A far-future deadline, so this retry entry can only be dropped when the
        // stuck room head is released, never by expiring.
        failed.insert(
            seq + 1,
            Instant::now() + std::time::Duration::from_secs(3600),
        );
        retry_room_queues(&store, &vault, &codec, &mut failed)
            .await
            .unwrap();
        assert_eq!(failed.len(), 1, "a still-stuck head must not be retried");
        assert!(store.hub_room_release_held(&room, 3).unwrap());
        retry_room_queues(&store, &vault, &codec, &mut failed)
            .await
            .unwrap();
        assert!(failed.is_empty());
    }
}

#[tokio::test]
async fn unavailable_epoch_holds_then_drains_in_order_when_key_arrives() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("unavailable.db");
    let desc = prefrontal_core_store::dev_descriptor("unavailable", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let conn = Connection::open(path).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let room = "missing-key";
    let seed = frame(&codec, &vault, &create(room), 1, 0).await;
    vault.epoch.store(2, Ordering::Relaxed);
    let next = frame(&codec, &vault, &post(room), 2, 1).await;
    vault.unavailable.store(1, Ordering::Relaxed);
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &seed, 1)
            .await
            .unwrap(),
        HubIntake::Held
    );
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &next, 2)
            .await
            .unwrap(),
        HubIntake::Queued
    );
    assert!(store.get_room(room).unwrap().is_none());
    assert_eq!(notice_count(&conn), 0);
    drop(store);

    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    vault.unavailable.store(0, Ordering::Relaxed);
    retry_room_queues(&store, &vault, &codec, &mut HashMap::new())
        .await
        .unwrap();
    assert_eq!(store.get_room(room).unwrap().unwrap().head_seq, 2);
    assert_eq!(store.hub_room_checkpoint().unwrap(), 2);
    assert_eq!(notice_count(&conn), 0);
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
}

#[tokio::test]
async fn permanently_opaque_history_never_consumes_a_number_or_allows_switched() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("opaque.db");
    let desc = prefrontal_core_store::dev_descriptor("opaque", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let conn = Connection::open(path).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    for (i, (room, kind)) in [
        ("opaque-enter", RoomEventKind::Enter),
        ("opaque-poll", RoomEventKind::PollOpen),
    ]
    .into_iter()
    .enumerate()
    {
        // Use an authentic seed on a different subject so the failed history is
        // the next frame of an unbroken chain, not a missing-previous-seq case.
        let base = i as u64 * 4 + 1;
        let initial = frame(&codec, &vault, &create("snapshot-source"), base, 0).await;
        if i == 0 {
            assert_eq!(
                receive_room_delivery(&store, &vault, &codec, &initial, 1)
                    .await
                    .unwrap(),
                HubIntake::Applied
            );
        }
        let mut room_record = store.get_room("snapshot-source").unwrap().unwrap().room;
        room_record.room_id = room.into();
        let snapshot = HubRoomSnapshot {
            room: room_record,
            members: Vec::new(),
            head: 1,
            operator_read: 0,
        };
        let mut seed = create(room);
        seed.payload = HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Seed {
                snapshot: Box::new(snapshot.clone()),
            }),
        };
        let seed = frame(&codec, &vault, &seed, base + 1, 0).await;
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &seed, 2)
                .await
                .unwrap(),
            HubIntake::Applied
        );
        let mut history = post(room);
        history.event_id = hub_room_event_id(room, BOX, "h", "1");
        history.payload = HubRoomPayload::History {
            event: RoomEventRecord {
                room_id: room.into(),
                seq: 1,
                kind,
                author: RoomEventAuthor::member(&RoomIdentity::new("pi", "chair")),
                lane: None,
                deliver: None,
                body: serde_json::json!({}),
                created_at: 1000,
            },
            author_agent_id: None,
        };
        let mut damaged = frame(&codec, &vault, &history, base + 2, base + 1).await;
        let mut wire: Envelope = serde_json::from_slice(&damaged.wire).unwrap();
        wire.ciphertext = URL_SAFE_NO_PAD.encode(b"unopenable history");
        damaged.wire = serde_json::to_vec(&wire).unwrap();
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &damaged, 3)
                .await
                .unwrap(),
            HubIntake::Gapped
        );
        assert_eq!(
            store.hub_room_receipt_seq(room, &history.event_id).unwrap(),
            None
        );
        let mut switched = post(room);
        switched.event_id = hub_room_event_id(room, BOX, "s", "switched");
        switched.payload = HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Switched {
                snapshot: Box::new(snapshot),
            }),
        };
        let incoming = frame(&codec, &vault, &switched, base + 3, base + 2).await;
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &incoming, 4)
                .await
                .unwrap(),
            HubIntake::Ignored
        );
        assert_eq!(fault(&conn, room).as_deref(), Some("gapped"));
        assert!(store
            .list_room_events_in_seq_range(room, 1, 99)
            .unwrap()
            .is_empty());
    }
    assert_eq!(notice_count(&conn), 2);
}
