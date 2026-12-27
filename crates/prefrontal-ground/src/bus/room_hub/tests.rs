use super::*;
use cortexkit_claustrum_client::decode_fleet_epoch_open_reply;
use prefrontal_core::rooms::{
    BoardLane, CreateRoomInput, JoinPolicy, RoomIdentity, RoomKind, RoomPostInput,
};
use prefrontal_core_store::room_hub::{hub_room_event_id, HubRoomCommand, HubRoomPayload};
use std::collections::BTreeMap;
use std::sync::Mutex;

mod shared;

const BOX: &str = "0123456789abcdef0123456789abcdef";

type SealedRecords = BTreeMap<Vec<u8>, (u32, Vec<u8>, Vec<u8>)>;

struct Vault {
    epoch: AtomicU32,
    unavailable: AtomicU32,
    records: Mutex<SealedRecords>,
}

impl Vault {
    fn new() -> Self {
        Self {
            epoch: AtomicU32::new(1),
            unavailable: AtomicU32::new(0),
            records: Mutex::new(BTreeMap::new()),
        }
    }
}

#[async_trait]
impl RoomHubSeal for Vault {
    async fn seal(&self, request: FleetEpochSealRequest<'_>) -> Result<FleetEpochSeal, String> {
        let epoch = self.epoch.load(Ordering::Relaxed);
        let mut records = self.records.lock().unwrap();
        let ciphertext = records.len().to_le_bytes().to_vec();
        records.insert(
            ciphertext.clone(),
            (
                epoch,
                request.aad.to_vec(),
                request.plaintext.expose().clone(),
            ),
        );
        Ok(FleetEpochSeal {
            epoch,
            nonce: [42; 24],
            ciphertext,
        })
    }

    async fn open(&self, request: FleetEpochOpenRequest<'_>) -> FleetEpochOpenResult {
        if self.unavailable.load(Ordering::Relaxed) == request.epoch {
            return decode_fleet_epoch_open_reply(
                br#"{"result":{"error":{"code":"fleet_epoch_unavailable","class":"permanent"}}}"#,
            );
        }
        let records = self.records.lock().unwrap();
        let record = records
            .get(request.ciphertext)
            .filter(|(epoch, aad, _)| *epoch == request.epoch && *aad == request.aad)
            .map(|(_, _, bytes)| Secret::new(bytes.clone()));
        record.map_or_else(
            || {
                decode_fleet_epoch_open_reply(
            br#"{"result":{"error":{"code":"fleet_epoch_open_failed","class":"permanent"}}}"#,
        )
            },
            Ok,
        )
    }
}

#[derive(Default)]
struct FakeHub {
    frames: Mutex<Vec<(String, HubRoomDelivery)>>,
    sequence: std::sync::atomic::AtomicU64,
    conflicts: AtomicU32,
    hide_next_head: std::sync::atomic::AtomicBool,
    lose_ack: std::sync::atomic::AtomicBool,
    fail_lookup: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl RoomHubLookup for FakeHub {
    async fn find_messages(
        &self,
        subject: &str,
        after: u64,
        ids: &HashSet<String>,
    ) -> Result<HashMap<String, u64>, String> {
        if self.fail_lookup.load(Ordering::Relaxed) {
            return Err("hub read failed".into());
        }
        Ok(self
            .frames
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, frame)| {
                frame.subject == subject && frame.stream_seq > after && ids.contains(id)
            })
            .map(|(id, frame)| (id.clone(), frame.stream_seq))
            .collect())
    }
}

#[async_trait]
impl RoomHubPublish for FakeHub {
    async fn subject_head(
        &self,
        subject: &str,
        first: bool,
    ) -> Result<Option<HubSubjectHead>, String> {
        if !first && self.hide_next_head.swap(false, Ordering::Relaxed) {
            return Ok(None);
        }
        let frames = self.frames.lock().unwrap();
        let mut subject_frames = frames.iter().filter(|(_, frame)| frame.subject == subject);
        Ok((if first {
            subject_frames.next()
        } else {
            subject_frames.next_back()
        })
        .map(|(id, frame)| HubSubjectHead {
            stream_seq: frame.stream_seq,
            message_id: Some(id.clone()),
        }))
    }

    async fn publish(
        &self,
        subject: &str,
        id: &str,
        prev: u64,
        wire: Vec<u8>,
    ) -> Result<HubPublishAck, String> {
        let mut frames = self.frames.lock().unwrap();
        let last = frames
            .iter()
            .rev()
            .find(|(_, f)| f.subject == subject)
            .map_or(0, |(_, f)| f.stream_seq);
        if last != prev {
            self.conflicts.fetch_add(1, Ordering::Relaxed);
            return Ok(HubPublishAck::Conflict);
        }
        let stream_seq = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        frames.push((
            id.into(),
            HubRoomDelivery {
                stream_seq,
                subject: subject.into(),
                wire,
            },
        ));
        if self.lose_ack.swap(false, Ordering::Relaxed) {
            return Err("lost publish ack".into());
        }
        Ok(HubPublishAck::Stored(stream_seq))
    }
}

fn create(room_id: &str) -> HubRoomRecord {
    HubRoomRecord {
        event_id: hub_room_event_id(room_id, BOX, "l", "1"),
        room_id: room_id.into(),
        origin_box: BOX.into(),
        created_at: 1000,
        reseed: None,
        payload: HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Create {
                chair: RoomIdentity::new("pi", "chair"),
                operator: None,
                input: CreateRoomInput {
                    mode: RoomKind::Channel,
                    join_policy: JoinPolicy::InviteOnly,
                    ..CreateRoomInput::meeting("channel", Vec::new())
                },
            }),
        },
    }
}

fn post(room_id: &str) -> HubRoomRecord {
    HubRoomRecord {
        event_id: hub_room_event_id(room_id, BOX, "l", "2"),
        room_id: room_id.into(),
        origin_box: BOX.into(),
        created_at: 2000,
        reseed: None,
        payload: HubRoomPayload::Post {
            verified: Vec::new(),
            author: RoomIdentity::new("pi", "chair"),
            author_agent_id: None,
            operator: None,
            urgent: false,
            deliver: Some("phone".into()),
            lane: Some(BoardLane::Status),
            via_flow: None,
            reply_event_id: None,
            writer_sends_alerts: true,
            input: RoomPostInput {
                text: "plaintext sentinel never enters the hub".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: None,
            },
        },
    }
}

#[tokio::test]
async fn a_queued_room_post_is_not_published_by_a_replaced_or_no_longer_owning_computer() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};
    let dir = prefrontal_core_store::ScratchDir::new("hub-replaced-publisher");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "hub-replaced-publisher",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
    store.adopt_daemon_machine_id(BOX, 1).unwrap();
    let hub = FakeHub::default();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let room = "left-room";
    store.hub_room_enqueue(&create(room)).unwrap();
    assert!(publish_room_head(&store, &hub, &vault, &codec, 2001)
        .await
        .unwrap());
    let mut queued = post(room);
    let HubRoomPayload::Post {
        author_agent_id, ..
    } = &mut queued.payload
    else {
        unreachable!()
    };
    *author_agent_id = Some("old-author".into());
    store.hub_room_enqueue(&queued).unwrap();
    let mut verdict = Replacement {
        id: "old-box".into(),
        by: None,
        at_ms: 2002,
        state: ReplacementState::Replaced,
    };
    store
        .observe_computer_replacement(verdict.clone(), 2002)
        .unwrap();
    assert!(!publish_room_head(&store, &hub, &vault, &codec, 2003)
        .await
        .unwrap());
    verdict.state = ReplacementState::Kept;
    store.observe_computer_replacement(verdict, 2004).unwrap();
    assert!(!publish_room_head(&store, &hub, &vault, &codec, 2005)
        .await
        .unwrap());
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "old-author".into(),
            status: "held_elsewhere".into(),
            holder: Some("other-box".into()),
            holder_box: None,
            holder_name: None,
            epoch: 1,
            observed_at_ms: 2006,
        })
        .unwrap();
    assert!(publish_room_head(&store, &hub, &vault, &codec, 2007)
        .await
        .unwrap());
    assert_eq!(hub.frames.lock().unwrap().len(), 1);
    assert!(store.hub_room_outbox_head(2008).unwrap().is_none());
}

#[tokio::test]
async fn hashed_room_round_trip_and_lost_acks_do_not_duplicate() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a = prefrontal_core_store::dev_descriptor(
        "hub-a",
        dir.path().join("a.db").display().to_string(),
    );
    let b = prefrontal_core_store::dev_descriptor(
        "hub-b",
        dir.path().join("b.db").display().to_string(),
    );
    let a = prefrontal_core_store::open_migrated_for_tests(&a).unwrap();
    a.adopt_daemon_machine_id(BOX, 1).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let hub = FakeHub::default();
    for room in ["Room.with space", "部屋"] {
        a.hub_room_enqueue(&create(room)).unwrap();
        a.hub_room_enqueue(&post(room)).unwrap();
        hub.lose_ack.store(true, Ordering::Relaxed);
        assert!(publish_room_head(&a, &hub, &vault, &codec, 2001)
            .await
            .is_err());
        assert!(publish_room_head(&a, &hub, &vault, &codec, 2002)
            .await
            .unwrap());
        vault.epoch.store(2, Ordering::Relaxed);
        assert!(publish_room_head(&a, &hub, &vault, &codec, 2003)
            .await
            .unwrap());
    }
    let frames = hub.frames.into_inner().unwrap();
    assert_eq!(frames.len(), 4);
    let replica = prefrontal_core_store::open_migrated_for_tests(&b).unwrap();
    for (id, frame) in &frames {
        assert!(frame.subject.starts_with("ck.fleet.room.x-"));
        assert_eq!(id.len(), 64);
        assert!(!String::from_utf8_lossy(&frame.wire).contains("plaintext sentinel"));
        assert_eq!(
            receive_room_delivery(&replica, &vault, &codec, frame, 50_000)
                .await
                .unwrap(),
            HubIntake::Applied
        );
    }
    drop(replica);
    let replica = prefrontal_core_store::open_migrated_for_tests(&b).unwrap();
    assert_eq!(
        receive_room_delivery(&replica, &vault, &codec, &frames[3].1, 60_000)
            .await
            .unwrap(),
        HubIntake::Ignored
    );
    for room in ["Room.with space", "部屋"] {
        let posts = replica.list_room_events_in_seq_range(room, 2, 2).unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].room_id, room);
        assert_eq!(posts[0].lane, Some(BoardLane::Status));
        assert_eq!(posts[0].deliver.as_deref(), Some("phone"));
        assert_eq!(
            posts[0].body["text"],
            "plaintext sentinel never enters the hub"
        );
        assert_eq!(replica.bus_room_announcements(room).unwrap().len(), 2);
    }
}

async fn frame(
    codec: &RoomHubCodec,
    vault: &Vault,
    record: &HubRoomRecord,
    stream_seq: u64,
    prev: u64,
) -> HubRoomDelivery {
    HubRoomDelivery {
        stream_seq,
        subject: hub_room_subject(&record.room_id).unwrap(),
        wire: codec.seal(vault, record, prev).await.unwrap(),
    }
}

#[tokio::test]
async fn stuck_room_drains_in_order_after_restart_without_rewinding_checkpoint() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("replica.db");
    let desc = prefrontal_core_store::dev_descriptor("hub-replica", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    for (i, room) in ["r", "s", "faulted"].into_iter().enumerate() {
        let frame = frame(&codec, &vault, &create(room), i as u64 + 1, 0).await;
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &frame, 2000)
                .await
                .unwrap(),
            HubIntake::Applied
        );
    }
    let conn = rusqlite::Connection::open(&path).unwrap();
    let fail_posts = "CREATE TRIGGER test_disk_error BEFORE INSERT ON room_events WHEN NEW.room_id='r' AND NEW.kind='post'
        BEGIN SELECT RAISE(ABORT, 'test write failure'); END;";
    conn.execute_batch(fail_posts).unwrap();
    let r10 = frame(&codec, &vault, &post("r"), 10, 1).await;
    let s11 = frame(&codec, &vault, &post("s"), 11, 2).await;
    let mut next = post("r");
    next.event_id = hub_room_event_id("r", BOX, "l", "3");
    next.created_at = 20_000;
    let r12 = frame(&codec, &vault, &next, 12, 10).await;
    for (frame, outcome) in [
        (r10, HubIntake::Held),
        (s11, HubIntake::Applied),
        (r12, HubIntake::Queued),
    ] {
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &frame, 30_000)
                .await
                .unwrap(),
            outcome
        );
    }
    assert_eq!(store.hub_room_checkpoint().unwrap(), 12);
    assert!(store
        .list_room_events_in_seq_range("r", 2, 99)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .list_room_events_in_seq_range("s", 2, 99)
            .unwrap()
            .len(),
        1
    );
    let notices = || {
        conn.query_row(
            "SELECT count(*) FROM user_notice WHERE sender_kind='module'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(notices(), 1);

    let read = |room, seq: u64| HubRoomRecord {
        event_id: hub_room_event_id(room, BOX, "l", &seq.to_string()),
        payload: HubRoomPayload::Read {
            n: 1,
            event_id: None,
        },
        ..post(room)
    };
    vault.epoch.store(2, Ordering::Relaxed);
    vault.unavailable.store(2, Ordering::Relaxed);
    for (room, seq, prev) in [("s", 13, 11), ("faulted", 14, 3)] {
        let held = frame(&codec, &vault, &read(room, seq), seq, prev).await;
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &held, 30_000)
                .await
                .unwrap(),
            HubIntake::Held
        );
    }
    vault.epoch.store(1, Ordering::Relaxed);
    // Faulting a room now clears its queue. Leave the held row in place to
    // exercise a faulted subject with leftover queued data.
    conn.execute(
        "UPDATE room_hub_subject SET fault='gapped' WHERE room_id='faulted'",
        [],
    )
    .unwrap();
    const TAIL_END: u64 = 142;
    let mut previous = 12;
    for seq in 15..=TAIL_END {
        let tail = frame(&codec, &vault, &read("r", seq), seq, previous).await;
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &tail, 30_000)
                .await
                .unwrap(),
            HubIntake::Queued
        );
        previous = seq;
    }
    conn.execute_batch(
        "CREATE TABLE test_applied(hub_seq INTEGER NOT NULL);
         CREATE TRIGGER test_record_apply AFTER INSERT ON room_hub_receipt
         WHEN NEW.outcome='applied' BEGIN INSERT INTO test_applied VALUES (NEW.hub_seq); END;",
    )
    .unwrap();
    conn.execute_batch("DROP TRIGGER test_disk_error;").unwrap();
    drop(store);
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    vault.unavailable.store(0, Ordering::Relaxed);
    retry_room_queues(&store, &vault, &codec, &mut HashMap::new())
        .await
        .unwrap();
    assert_eq!(store.hub_room_checkpoint().unwrap(), TAIL_END);
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
    let applied = conn
        .prepare("SELECT hub_seq FROM test_applied ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    // Both ready heads are applied in the first round, before taking r's next head.
    assert_eq!(
        applied,
        [10, 13, 12]
            .into_iter()
            .chain(15..=TAIL_END as i64)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        conn.query_row(
            "SELECT hub_seq FROM room_hub_queue WHERE room_id='faulted'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        14
    );
    assert_eq!(
        store
            .hub_room_receipt_seq("r", &post("r").event_id)
            .unwrap(),
        Some(10)
    );
    assert_eq!(
        store.hub_room_receipt_seq("r", &next.event_id).unwrap(),
        Some(12)
    );
    assert_eq!(
        store
            .list_room_events_in_seq_range("r", 2, 99)
            .unwrap()
            .iter()
            .map(|e| e.created_at)
            .collect::<Vec<_>>(),
        [2000, 20_000]
    );
    assert_eq!(notices(), 1);
    conn.execute_batch(fail_posts).unwrap();
    next.event_id = hub_room_event_id("r", BOX, "l", "4");
    next.created_at = 30_000;
    let second_incident = frame(&codec, &vault, &next, TAIL_END + 1, TAIL_END).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &second_incident, 30_000)
            .await
            .unwrap(),
        HubIntake::Held
    );
    assert_eq!(
        notices(),
        2,
        "same fault, distinct incident, first notice retained"
    );
}

#[tokio::test(start_paused = true)]
async fn stuck_queue_head_retries_after_storage_recovers_on_the_same_connection() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("retry-stuck.db");
    let desc = prefrontal_core_store::dev_descriptor("retry-stuck", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let room = "retry-room";
    let created = frame(&codec, &vault, &create(room), 1, 0).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &created, 2_000)
            .await
            .unwrap(),
        HubIntake::Applied
    );
    let record = post(room);
    let delivery = frame(&codec, &vault, &record, 2, 1).await;
    assert_eq!(
        store
            .hub_room_hold_stuck(&delivery, &codec.open(&vault, &delivery).await, 2_001)
            .unwrap(),
        HubIntake::Held
    );

    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER test_fail_post BEFORE INSERT ON room_events WHEN NEW.kind='post'
        BEGIN SELECT RAISE(ABORT, 'post storage unavailable'); END",
    )
    .unwrap();
    let mut retries = HashMap::new();
    let deadline = retry_room_queues(&store, &vault, &codec, &mut retries)
        .await
        .unwrap()
        .unwrap();
    assert!(store.hub_room_queue_is_stuck(2).unwrap());
    conn.execute_batch("DROP TRIGGER test_fail_post").unwrap();
    assert_eq!(deadline, Instant::now() + QUEUE_RETRY_DELAY);
    assert_eq!(
        retry_room_queues(&store, &vault, &codec, &mut retries)
            .await
            .unwrap(),
        Some(deadline)
    );
    assert_eq!(
        store.hub_room_receipt_seq(room, &record.event_id).unwrap(),
        None
    );
    tokio::time::advance(QUEUE_RETRY_DELAY).await;
    retry_room_queues(&store, &vault, &codec, &mut retries)
        .await
        .unwrap();
    assert_eq!(
        store.hub_room_receipt_seq(room, &record.event_id).unwrap(),
        Some(2)
    );
    assert!(store.hub_room_queue_heads().unwrap().is_empty());
}

#[tokio::test]
async fn refusal_rolls_back_create_before_recording_receipt_and_post_is_inert() {
    use prefrontal_core::rooms::RoomInviteeInput;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("replica.db");
    let desc = prefrontal_core_store::dev_descriptor("hub-refusal", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let mut rejected = create("bad");
    if let HubRoomPayload::State { command } = &mut rejected.payload {
        if let HubRoomCommand::Create { input, .. } = command.as_mut() {
            input.invitees.push(RoomInviteeInput::member("pi", "chair"));
        }
    }
    let rejected_frame = frame(&codec, &vault, &rejected, 1, 0).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &rejected_frame, 5000)
            .await
            .unwrap(),
        HubIntake::Rejected
    );
    assert_eq!(
        store
            .hub_room_receipt_seq("bad", &rejected.event_id)
            .unwrap(),
        Some(1)
    );
    assert!(store.room_mode("bad").unwrap().is_none());
    assert!(store
        .list_room_events_in_seq_range("bad", 1, 99)
        .unwrap()
        .is_empty());
    assert!(store.bus_room_announcements("bad").unwrap().is_empty());

    let created = frame(&codec, &vault, &create("good"), 2, 0).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &created, 5000)
            .await
            .unwrap(),
        HubIntake::Applied
    );
    let mut invalid_post = post("good");
    if let HubRoomPayload::Post { input, .. } = &mut invalid_post.payload {
        input.reply_to_seq = Some(99);
    }
    let invalid_frame = frame(&codec, &vault, &invalid_post, 3, 2).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &invalid_frame, 5000)
            .await
            .unwrap(),
        HubIntake::Rejected
    );
    let conn = rusqlite::Connection::open(&path).unwrap();
    let state: String = conn
        .query_row(
            "SELECT hub_state FROM room_events WHERE room_id='good' AND seq=2",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "inert");
    assert_eq!(store.bus_room_announcements("good").unwrap().len(), 1);
}

#[tokio::test]
async fn only_the_pinned_daemon_box_can_queue_or_publish() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("replica.db");
    let desc = prefrontal_core_store::dev_descriptor("hub-identity", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let hub = FakeHub::default();
    assert!(store.hub_room_enqueue(&create("r")).is_err());
    let conn = rusqlite::Connection::open(&path).unwrap();
    let notices = || {
        conn.query_row(
            "SELECT count(*) FROM user_notice WHERE sender_kind='module'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(notices(), 1);
    store.adopt_daemon_machine_id(BOX, 10).unwrap();
    store.hub_room_enqueue(&create("r")).unwrap();
    store
        .adopt_daemon_machine_id("fedcba9876543210fedcba9876543210", 20)
        .unwrap();
    assert!(!publish_room_head(&store, &hub, &vault, &codec, 30)
        .await
        .unwrap());
    assert!(store.hub_room_enqueue(&post("r")).is_err());
    assert!(hub.frames.lock().unwrap().is_empty());
    assert_eq!(notices(), 2);
}

#[tokio::test]
async fn tampered_class_gaps_once_without_a_content_row_and_keeps_receiving() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let path = dir.path().join("replica.db");
    let desc = prefrontal_core_store::dev_descriptor("hub-continuity", path.display().to_string());
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let initial = frame(&codec, &vault, &create("r"), 10, 0).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &initial, 10)
            .await
            .unwrap(),
        HubIntake::Applied
    );
    let next_post = frame(&codec, &vault, &post("r"), 40, 10).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &next_post, 40)
            .await
            .unwrap(),
        HubIntake::Applied
    );
    let mut next = post("r");
    next.event_id = hub_room_event_id("r", BOX, "l", "3");
    next.created_at = 20_000;
    let mut damaged = frame(&codec, &vault, &next, 41, 40).await;
    let mut wire: serde_json::Value = serde_json::from_slice(&damaged.wire).unwrap();
    wire["clear"]["class"] = serde_json::json!("read");
    damaged.wire = serde_json::to_vec(&wire).unwrap();
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &damaged, 50)
            .await
            .unwrap(),
        HubIntake::Gapped
    );
    assert_eq!(
        store.hub_room_receipt_seq("r", &next.event_id).unwrap(),
        None
    );
    assert!(store
        .list_room_events_in_seq_range("r", 3, 99)
        .unwrap()
        .is_empty());
    let conn = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(continuity::fault(&conn, "r").as_deref(), Some("gapped"));
    assert_eq!(continuity::notice_count(&conn), 1);
    conn.execute("DELETE FROM user_notice WHERE sender_kind='module'", [])
        .unwrap();
    drop(store);
    let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
    let arrival = frame(&codec, &vault, &next, 42, 41).await;
    assert_eq!(
        receive_room_delivery(&store, &vault, &codec, &arrival, 60)
            .await
            .unwrap(),
        HubIntake::Ignored
    );
    assert_eq!(store.hub_room_checkpoint().unwrap(), 42);
    assert_eq!(continuity::received_through(&conn, "r"), 42);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM user_notice WHERE sender_kind='module'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn meeting_create_does_not_drive_on_either_receivers_clock() {
    use prefrontal_core::rooms::{RoomEventKind, RoomInviteeInput};
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let mut record = create("meeting");
    let HubRoomPayload::State { command } = &mut record.payload else {
        unreachable!()
    };
    let HubRoomCommand::Create { input, .. } = command.as_mut() else {
        unreachable!()
    };
    *input = CreateRoomInput {
        start_deadline_ms: Some(1000),
        ..CreateRoomInput::meeting("Meeting", vec![RoomInviteeInput::member("pi", "invitee")])
    };
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let frame = frame(&codec, &vault, &record, 1, 0).await;
    let mut recordings = Vec::new();
    for (name, received_at) in [("a", 1001), ("b", 100_000)] {
        let path = dir.path().join(format!("{name}.db"));
        let desc = prefrontal_core_store::dev_descriptor("hub-meeting", path.display().to_string());
        let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
        assert_eq!(
            receive_room_delivery(&store, &vault, &codec, &frame, received_at)
                .await
                .unwrap(),
            HubIntake::Applied
        );
        let events = store
            .list_room_events_in_seq_range("meeting", 1, 99)
            .unwrap();
        assert_eq!(
            events.iter().map(|event| event.kind).collect::<Vec<_>>(),
            [RoomEventKind::Rsvp, RoomEventKind::Invite]
        );
        assert!(events.iter().all(|event| event.created_at == 1000));
        recordings.push(serde_json::to_value(events).unwrap());
    }
    assert_eq!(recordings[0], recordings[1]);
}

#[tokio::test]
async fn history_echoes_and_compound_events_have_stable_numbers_on_both_stores() {
    use prefrontal_core::rooms::{
        AdjournRoomInput, RoomEventAuthor, RoomEventKind, RoomEventRecord, RoomMemberRole,
        RoomRecord, RoomRsvp, RoomState, StartPolicy,
    };
    use prefrontal_core_store::room_hub::{HubRoomMember, HubRoomSnapshot};
    use prefrontal_core_store::{operator_identity, OperatorRoomCaller, RoomMemberTarget};
    use serde_json::json;

    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let room = "compound";
    let chair = RoomIdentity::new("pi", "chair");
    let holder = RoomIdentity::new("pi", "holder");
    let seat = |identity, role, agent: Option<&str>| HubRoomMember {
        identity,
        role,
        agent_id: agent.map(str::to_owned),
        display_name: None,
        rsvp: RoomRsvp::Accepted,
        last_route: None,
        created_at: 1,
        updated_at: 1,
    };
    let snapshot = |head| {
        Box::new(HubRoomSnapshot {
            room: RoomRecord {
                room_id: room.into(),
                mode: RoomKind::Meeting,
                join_policy: JoinPolicy::InviteOnly,
                title: "Meeting".into(),
                created_by: chair.clone(),
                state: RoomState::Active,
                is_primary: false,
                agenda_json: None,
                min_quorum: 1,
                start_deadline_at: 10,
                entry_grace_ms: 10,
                stage_timeout_ms: 10,
                adjourn_deadline_ms: 10,
                max_meeting_lifetime_ms: 10,
                start_policy: StartPolicy::Cancel,
                created_at: 1,
                updated_at: 1,
                state_changed_at: 1,
                starting_at: Some(1),
                meeting_started_at: Some(1),
                adjourn_deadline_anchor_at: Some(1),
            },
            members: vec![
                seat(chair.clone(), RoomMemberRole::Chair, None),
                seat(holder.clone(), RoomMemberRole::Member, Some("agent-holder")),
                seat(operator_identity(), RoomMemberRole::Human, None),
            ],
            head,
            operator_read: 0,
        })
    };
    let state = |id: &str, created_at, command| HubRoomRecord {
        event_id: id.into(),
        room_id: room.into(),
        origin_box: BOX.into(),
        created_at,
        reseed: None,
        payload: HubRoomPayload::State {
            command: Box::new(command),
        },
    };
    let history = |id: &str, seq, kind, body| HubRoomRecord {
        event_id: id.into(),
        room_id: room.into(),
        origin_box: BOX.into(),
        created_at: 5,
        reseed: None,
        payload: HubRoomPayload::History {
            author_agent_id: None,
            event: RoomEventRecord {
                room_id: room.into(),
                seq,
                kind,
                author: RoomEventAuthor::member(&chair),
                body,
                lane: None,
                deliver: None,
                created_at: 5,
            },
        },
    };
    let vault = Vault::new();
    let codec = RoomHubCodec::default();
    let grant_id = hub_room_event_id(room, BOX, "h", "1");
    let poll_id = hub_room_event_id(room, BOX, "h", "2");
    let records = [
        state(
            "seed",
            1,
            HubRoomCommand::Seed {
                snapshot: snapshot(2),
            },
        ),
        history(
            &grant_id,
            1,
            RoomEventKind::StageGrant,
            json!({"target":{"harness":"pi","sessionId":"holder"}}),
        ),
        history(
            &poll_id,
            2,
            RoomEventKind::PollOpen,
            json!({"pollId":"p","question":"Ready?","options":["yes","no"]}),
        ),
        state(
            "switched",
            6,
            HubRoomCommand::Switched {
                snapshot: snapshot(2),
            },
        ),
        state(
            "role",
            7,
            HubRoomCommand::Role {
                member: holder.clone(),
                previous: RoomMemberRole::Member,
                role: RoomMemberRole::Chair,
            },
        ),
        state(
            "role-back",
            8,
            HubRoomCommand::Role {
                member: holder.clone(),
                previous: RoomMemberRole::Chair,
                role: RoomMemberRole::Member,
            },
        ),
        state(
            "role",
            7,
            HubRoomCommand::Role {
                member: holder.clone(),
                previous: RoomMemberRole::Member,
                role: RoomMemberRole::Chair,
            },
        ),
        state(
            "remove",
            8,
            HubRoomCommand::Remove {
                target: RoomMemberTarget::AgentId("agent-holder".into()),
                operator: OperatorRoomCaller {
                    display_name: "Operator".into(),
                    device: RoomIdentity::new("ck-operator", "phone"),
                },
            },
        ),
        state(
            "adjourn",
            9,
            HubRoomCommand::Adjourn {
                chair: chair.clone(),
                input: AdjournRoomInput {
                    minutes: None,
                    now: None,
                },
            },
        ),
    ];

    let mut frames = Vec::new();
    for (index, record) in records.iter().enumerate() {
        if index == 4 {
            // Retire epoch 1 for new seals; its existing messages remain openable.
            vault.epoch.store(2, Ordering::Relaxed);
        }
        frames.push(frame(&codec, &vault, record, index as u64 + 1, index as u64).await);
    }
    assert_eq!(
        serde_json::from_slice::<Envelope>(&frames[3].wire)
            .unwrap()
            .clear
            .epoch,
        1
    );
    assert_eq!(
        serde_json::from_slice::<Envelope>(&frames[4].wire)
            .unwrap()
            .clear
            .epoch,
        2
    );

    let mut copies = Vec::new();
    for name in ["a", "b"] {
        let path = dir.path().join(format!("{name}.db"));
        let desc =
            prefrontal_core_store::dev_descriptor("hub-compound", path.display().to_string());
        let store = prefrontal_core_store::open_migrated_for_tests(&desc).unwrap();
        for (index, incoming) in frames.iter().enumerate() {
            assert_eq!(
                receive_room_delivery(
                    &store,
                    &vault,
                    &codec,
                    incoming,
                    if name == "a" { 10 } else { 100_000 }
                )
                .await
                .unwrap(),
                if index == 6 {
                    HubIntake::Ignored
                } else {
                    HubIntake::Applied
                },
                "{}",
                records[index].event_id
            );
        }
        for (stream_seq, echo) in [
            (
                10,
                state(
                    "own-seed",
                    20,
                    HubRoomCommand::Seed {
                        snapshot: snapshot(0),
                    },
                ),
            ),
            (
                11,
                state(
                    "own-switched",
                    20,
                    HubRoomCommand::Switched {
                        snapshot: snapshot(0),
                    },
                ),
            ),
        ] {
            store.hub_room_record_origin(room, &echo.event_id).unwrap();
            let incoming = frame(&codec, &vault, &echo, stream_seq, stream_seq - 1).await;
            assert_eq!(
                receive_room_delivery(&store, &vault, &codec, &incoming, 200_000)
                    .await
                    .unwrap(),
                HubIntake::Ignored
            );
            assert_eq!(
                store.hub_room_receipt_seq(room, &echo.event_id).unwrap(),
                Some(stream_seq)
            );
        }
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT seq,kind,event_id,body_json,hub_seq,created_at FROM room_events WHERE room_id=?1 ORDER BY seq").unwrap();
        let rows = stmt
            .query_map([room], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| (r.0, r.1.as_str(), r.2.as_str()))
                .collect::<Vec<_>>(),
            [
                (1, "stage_grant", grant_id.as_str()),
                (2, "poll_open", poll_id.as_str()),
                (3, "leave", "remove"),
                (4, "stage_release", "ev:6:remove:1:1"),
                (5, "poll_close", "adjourn"),
                (6, "adjourn", "ev:7:adjourn:1:1"),
            ]
        );
        assert_eq!(store.bus_room_announcements(room).unwrap().len(), 4);
        assert_eq!(continuity::notice_count(&conn), 0);
        copies.push(rows);
    }
    assert_eq!(copies[0], copies[1]);
}

mod continuity;
