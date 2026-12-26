use super::*;
use cortexkit_store_types::StorageDescriptor;
use prefrontal_core::rooms::{RoomEventRecord, RoomInviteeInput};
use prefrontal_core_store::bus_outbox::{with_room_announce_context, RoomAnnounceContext};
use prefrontal_core_store::room_hub::{HubRoomReseed, RoomPostAdmission};
use rusqlite::{params, Connection};

mod meetings;
mod publisher_schedule;
mod repair;
mod reseed;
mod residence;
mod restored_store;
mod sparse_history;

const REPLICA: &str = "fedcba9876543210fedcba9876543210";
const AGENT: &str = "agent_aaaaaaaa";
const REMOVED: &str = "agent_bbbbbbbb";
const OLD_HUB: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW_HUB: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Database {
    descriptor: StorageDescriptor,
    sql: Connection,
}

impl Database {
    fn new(dir: &tempfile::TempDir, name: &str) -> Self {
        let path = dir.path().join(format!("{name}.db"));
        let descriptor = prefrontal_core_store::dev_descriptor(name, path.display().to_string());
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        let sql = Connection::open(path).unwrap();
        drop(store);
        Self { descriptor, sql }
    }

    fn open(&self, box_id: &str) -> AlfonsoCoreStore {
        let store = prefrontal_core_store::open_migrated_for_tests(&self.descriptor).unwrap();
        store.adopt_daemon_machine_id(box_id, 1).unwrap();
        store.set_room_hub_unavailable(None);
        store
    }

    fn mode(&self, room: &str) -> String {
        self.sql
            .query_row("SELECT hub_mode FROM rooms WHERE room_id=?1", [room], |r| {
                r.get(0)
            })
            .unwrap()
    }

    fn records(&self, room: &str) -> Vec<(i64, String, u64)> {
        let mut stmt = self
            .sql
            .prepare("SELECT seq,event_id,hub_seq FROM room_events WHERE room_id=?1 ORDER BY seq")
            .unwrap();
        stmt.query_map([room], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                u64::try_from(r.get::<_, i64>(2)?).unwrap(),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    fn count(&self, query: &str) -> i64 {
        self.sql.query_row(query, [], |r| r.get(0)).unwrap()
    }
}

struct Fleet {
    hub: FakeHub,
    vault: Vault,
    codec: RoomHubCodec,
}

impl Fleet {
    fn new() -> Self {
        Self {
            hub: FakeHub::default(),
            vault: Vault::new(),
            codec: RoomHubCodec::default(),
        }
    }

    async fn stage(&self, store: &AlfonsoCoreStore) -> bool {
        room_reseed_tick(store, &self.hub, 80_000).await.unwrap()
    }

    async fn publish(&self, store: &AlfonsoCoreStore) -> Result<bool, String> {
        publish_room_head(store, &self.hub, &self.vault, &self.codec, 80_001).await
    }

    async fn drain(&self, store: &AlfonsoCoreStore) {
        for _ in 0..2_048 {
            if !self.publish(store).await.unwrap() && !self.stage(store).await {
                return;
            }
        }
        panic!("hub work did not settle");
    }

    fn frames(&self) -> Vec<(String, HubRoomDelivery)> {
        self.hub.frames.lock().unwrap().clone()
    }

    async fn receive_new(&self, store: &AlfonsoCoreStore) -> Vec<HubIntake> {
        self.receive_new_at(store, 100_000).await
    }

    async fn receive_new_at(&self, store: &AlfonsoCoreStore, now: i64) -> Vec<HubIntake> {
        let checkpoint = store.hub_room_checkpoint().unwrap();
        let mut outcomes = Vec::new();
        for (_, delivery) in self
            .frames()
            .into_iter()
            .filter(|(_, frame)| frame.stream_seq > checkpoint)
        {
            outcomes.push(
                receive_room_delivery(store, &self.vault, &self.codec, &delivery, now)
                    .await
                    .unwrap(),
            );
        }
        outcomes
    }

    async fn records(&self, room: &str) -> Vec<HubRoomRecord> {
        let subject = hub_room_subject(room).unwrap();
        let mut records = Vec::new();
        for (msg_id, frame) in self
            .frames()
            .into_iter()
            .filter(|(_, frame)| frame.subject == subject)
        {
            let HubRoomOpen::Opened(clear, record) = self.codec.open(&self.vault, &frame).await
            else {
                panic!("hub frame failed to open");
            };
            assert_eq!(hub_room_message_id(&clear.event_id), msg_id);
            records.push(*record);
        }
        records
    }
}

fn chair() -> RoomIdentity {
    RoomIdentity::new("pi", "chair")
}

fn channel(
    store: &AlfonsoCoreStore,
    room: &str,
    agent_id: Option<&str>,
    invitees: Vec<RoomInviteeInput>,
) {
    let context = RoomAnnounceContext {
        caller: chair(),
        caller_directory: "/fixture".into(),
    };
    let admission = with_room_announce_context(&context, || {
        store.admit_room_create(
            &chair(),
            &CreateRoomInput {
                room_id: Some(room.into()),
                mode: RoomKind::Channel,
                now: Some(1000),
                chair_agent_id: agent_id.map(str::to_owned),
                ..CreateRoomInput::meeting(room, invitees)
            },
        )
    })
    .unwrap();
    assert!(matches!(admission, RoomPostAdmission::Echoed(_)));
}

fn post_input(text: &str, now: i64) -> RoomPostInput {
    RoomPostInput {
        text: text.into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: None,
        now: Some(now),
    }
}

fn post_at_fence(store: &AlfonsoCoreStore, room: &str, text: &str, now: i64) -> RoomPostAdmission {
    store
        .admit_room_post(room, &chair(), &post_input(text, now), false, None, &[])
        .unwrap()
}

fn pending_id(admission: RoomPostAdmission) -> String {
    match admission {
        RoomPostAdmission::Pending { event_id } => event_id,
        other => panic!("expected pending hub post, got {other:?}"),
    }
}

fn transcript(store: &AlfonsoCoreStore, room: &str) -> Vec<RoomEventRecord> {
    store
        .list_room_events_in_seq_range(room, 1, i64::MAX)
        .unwrap()
}

fn assert_history(records: &[HubRoomRecord], expected: &[RoomEventRecord]) {
    assert!(
        matches!(&records[0].payload, HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Seed { .. }))
    );
    let index = expected.len() + 1;
    let head = expected.last().map_or(0, |event| event.seq);
    assert!(
        matches!(&records[index].payload, HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Switched { snapshot } if snapshot.head == head))
    );
    for (i, (record, original)) in records[1..index].iter().zip(expected).enumerate() {
        let HubRoomPayload::History { event, .. } = &record.payload else {
            panic!("a transcript row was not published as history");
        };
        assert_eq!(event, original);
        assert!(
            matches!(record.reseed, Some(HubRoomReseed::History { ordinal, .. }) if ordinal == i as i64 + 1)
        );
    }
}
mod live_writes;
