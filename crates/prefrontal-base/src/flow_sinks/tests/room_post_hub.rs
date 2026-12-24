//! `sink.room.post` in a room shared across computers: the reply waits for the
//! post to come back from the hub.
use super::*;
use prefrontal_core::rooms::types::*;
use prefrontal_core_store::room_hub::{
    hub_room_subject, HubIntake, HubRoomCommand, HubRoomDelivery, HubRoomOpen,
};

const AUTHOR: &str = "agent_0123456789abcdef";
const OTHER: &str = "agent_fedcba9876543210";
const ROOM: &str = "rm_fleet";
const NOW: i64 = 1_000_000;

struct Shared {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: rusqlite::Connection,
}

impl Shared {
    fn new() -> Self {
        let (dir, store, conn, _holder) = fixture(true);
        conn.execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
             VALUES(?1,'FIRST','first','assistant',1,1),(?2,'SECOND','second','assistant',1,1)",
            [AUTHOR, OTHER],
        )
        .unwrap();
        store
            .adopt_daemon_machine_id("0123456789abcdef0123456789abcdef", 1)
            .unwrap();
        store.set_room_hub_unavailable(None);
        let mut other = RoomInviteeInput::member("opencode", "ses-other");
        other.agent_id = Some(OTHER.into());
        let mut room = CreateRoomInput::meeting("fleet-notices", vec![other]);
        room.room_id = Some(ROOM.into());
        room.mode = RoomKind::Channel;
        room.chair_agent_id = Some(AUTHOR.into());
        room.now = Some(1);
        store.admit_room_create(&chair(), &room).unwrap();
        let shared = Self {
            _dir: dir,
            store: Arc::new(store),
            conn,
        };
        assert_eq!(pass_hub(&shared.store), HubIntake::Applied);
        shared
    }

    async fn post(&self, key: &str) -> Result<Value, SinkError> {
        send(&self.store, key).await
    }

    fn count(&self, sql: &str) -> i64 {
        self.conn.query_row(sql, [], |row| row.get(0)).unwrap()
    }
}

fn chair() -> RoomIdentity {
    RoomIdentity::new("opencode", "ses-chair")
}

/// Publish the oldest waiting write and return it to this computer.
fn pass_hub(store: &AlfonsoCoreStore) -> HubIntake {
    let entry = store.hub_room_outbox_head(NOW).unwrap().unwrap();
    // Only this room is on the hub, so its subject shares the hub's sequence.
    let previous = store.hub_room_checkpoint().unwrap();
    let seq = previous + 1;
    store.hub_room_stamp(&entry, seq, NOW).unwrap();
    let delivery = HubRoomDelivery {
        stream_seq: seq,
        subject: hub_room_subject(ROOM).unwrap(),
        wire: vec![],
    };
    let opened = HubRoomOpen::Opened(entry.record.clear(1, previous), Box::new(entry.record));
    store.hub_room_intake(&delivery, &opened, NOW).unwrap()
}

async fn send(store: &Arc<AlfonsoCoreStore>, key: &str) -> Result<Value, SinkError> {
    let (revocations, _delivery) = crate::flow_approvals::fixture::ready_cache().await;
    dispatch_live_with_revocations(
        store,
        &Arc::new(StatusLineHolder::default()),
        &crate::projects_consumer::DisabledProjectsConsumer,
        Some("reserved:basal"),
        ROOM_POST_OP,
        json!({
            "stamp": {"agent_id": AUTHOR},
            "room_id": ROOM,
            "text": "Daily total",
            "mentions": [OTHER],
            "receipt_key": key,
        }),
        NOW as u64,
        Some(revocations),
        Some(&cutover::run_stamp(
            "flow-x",
            Some("test-install"),
            Some(AUTHOR),
        )),
    )
    .await
}

/// Resolves once a post waits for the hub, without holding the runtime.
async fn until_queued(store: &AlfonsoCoreStore) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while store.hub_room_outbox_head(NOW).unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the post is queued for the hub");
}

fn receipt_key(key: &str) -> String {
    json!([ROOM_POST_OP, "flow-x", key]).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_requests_for_a_post_on_its_way_get_the_same_place() {
    let shared = Shared::new();
    let hub = async {
        until_queued(&shared.store).await;
        // The second request starts while the first one waits.
        let second = tokio::spawn({
            let store = Arc::clone(&shared.store);
            async move { send(&store, "twice").await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!second.is_finished());
        assert_eq!(pass_hub(&shared.store), HubIntake::Applied);
        second.await.unwrap().unwrap()
    };
    let (first, second) = tokio::join!(shared.post("twice"), hub);
    let first = first.unwrap();
    let seq = first["seq"].as_i64().unwrap();
    assert_eq!(first, json!({"room_id":ROOM,"seq":seq,"replayed":false}));
    assert_eq!(second, json!({"room_id":ROOM,"seq":seq,"replayed":true}));
    assert_eq!(
        shared.count("SELECT count(*) FROM room_events WHERE kind='post'"),
        1
    );
    assert_eq!(
        shared.count("SELECT max(seq) FROM room_events WHERE kind='post'"),
        seq
    );
}

#[tokio::test]
async fn a_retry_after_the_wait_ended_answers_from_the_post_that_landed() {
    let shared = Shared::new();
    // Send without the request's own wait, then wait a moment for nothing.
    let sent = dispatch_test_as(
        &shared.store,
        &StatusLineHolder::default(),
        Some("reserved:basal"),
        ROOM_POST_OP,
        json!({"stamp":board_stamp(),"room_id":ROOM,"text":"Daily total","mentions":[OTHER],"receipt_key":"slow"}),
        NOW as u64,
        Some(AUTHOR),
    )
    .unwrap_err();
    let waited = crate::flow_sinks::room_post::wait_for_hub(
        &shared.store,
        receipt_key("slow"),
        false,
        Duration::from_millis(50),
    )
    .await
    .unwrap_err();
    for refusal in [sent, waited] {
        assert_eq!(refusal.code, "sink_store_failed");
        assert_eq!(
            refusal.message,
            "The board operation could not be completed because of a storage error."
        );
        assert_eq!(refusal.detail, None);
    }
    assert_eq!(pass_hub(&shared.store), HubIntake::Applied);
    let retry = shared.post("slow").await.unwrap();
    let seq = shared.count("SELECT seq FROM room_events WHERE kind='post'");
    assert_eq!(retry, json!({"room_id":ROOM,"seq":seq,"replayed":true}));
    assert!(shared.store.hub_room_outbox_head(NOW).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejection_ends_the_wait_with_the_final_refusal() {
    let shared = Shared::new();
    shared
        .store
        .admit_room_state(
            ROOM,
            HubRoomCommand::Adjourn {
                chair: chair(),
                input: AdjournRoomInput {
                    minutes: None,
                    now: Some(NOW),
                },
            },
            NOW,
        )
        .unwrap()
        .unwrap();
    let hub = async {
        // The post is written behind the adjournment.
        tokio::time::timeout(Duration::from_secs(10), async {
            while shared.count("SELECT count(*) FROM room_hub_pending") < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pass_hub(&shared.store), HubIntake::Applied);
        assert_eq!(pass_hub(&shared.store), HubIntake::Rejected);
    };
    let (first, ()) = tokio::join!(shared.post("closing"), hub);
    assert_eq!(first.unwrap_err().code, "room_closed");
    assert_eq!(
        shared.post("closing").await.unwrap_err().code,
        "room_closed"
    );
}

/// The wait may not hold the lock that a revocation takes, or one slow post
/// would stop every other flow's writes behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_post_holds_neither_the_revocations_nor_the_writer() {
    let shared = Shared::new();
    let (revocations, _delivery) = crate::flow_approvals::fixture::ready_cache().await;
    let holder = Arc::new(StatusLineHolder::default());
    let stamp = cutover::run_stamp("flow-x", Some("test-install"), Some(AUTHOR));
    let waiting = dispatch_live_with_revocations(
        &shared.store,
        &holder,
        &crate::projects_consumer::DisabledProjectsConsumer,
        Some("reserved:basal"),
        ROOM_POST_OP,
        json!({"stamp":{"agent_id":AUTHOR},"room_id":ROOM,"text":"Slow","receipt_key":"held"}),
        NOW as u64,
        Some(Arc::clone(&revocations)),
        Some(&stamp),
    );
    let meanwhile = async {
        until_queued(&shared.store).await;
        let revoked = crate::flow_approvals::fixture::revoked_event().await;
        let list = Arc::clone(&revocations);
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || list.apply(&revoked)),
        )
        .await
        .expect("a revocation lands while the post waits")
        .unwrap();
        // The hub's delivery is itself a write to the store.
        assert_eq!(pass_hub(&shared.store), HubIntake::Applied);
    };
    let (reply, ()) = tokio::join!(waiting, meanwhile);
    assert_eq!(reply.unwrap()["replayed"], false);
}
