use super::*;
use crate::entorhinal_session_service::SessionService;
use async_nats::jetstream::{stream, with_domain};
use cortexkit_bus_naming::federation::{HUB_DOMAIN, HUB_ROOMS_STREAM, HUB_ROOMS_SUBJECT};
use prefrontal_bus_rig::ServerDiscovery;
use prefrontal_test_support::{TestDaemon, TestDaemonCommand};
use serde_json::Value;
use std::path::Path;
use subc_protocol::ErrorBody;

const ROOM: &str = "rm_restored";
const WAIT: Duration = Duration::from_secs(20);

struct NoSessions;

#[async_trait]
impl SessionService for NoSessions {
    async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, ErrorBody> {
        Err(ErrorBody::new("offline", "not available"))
    }
}

/// A real hub, because only the server keeps the position that a reader confirmed.
struct LiveHub {
    _server: TestDaemon,
    stream: stream::Stream,
    rooms: NatsRoomHub,
    vault: Vault,
    codec: RoomHubCodec,
}

impl LiveHub {
    async fn start(root: &Path) -> Self {
        let server = match ServerDiscovery::discover() {
            ServerDiscovery::Available(server) => server,
            ServerDiscovery::Skipped(skip) => {
                panic!("room restore test needs nats-server: {}", skip.reason)
            }
        };
        let (store_dir, ports_dir) = (root.join("nats"), root.join("nats-ports"));
        std::fs::create_dir_all(&store_dir).unwrap();
        std::fs::create_dir_all(&ports_dir).unwrap();
        // The JetStream domain has no command-line flag.
        let config = root.join("nats.conf");
        std::fs::write(
            &config,
            format!(
                "jetstream {{\n  store_dir: {}\n  domain: {HUB_DOMAIN}\n}}\n",
                serde_json::to_string(&store_dir.to_string_lossy()).unwrap(),
            ),
        )
        .unwrap();
        let child = TestDaemonCommand::new(&server.binary, root)
            .arg("-c")
            .arg(&config)
            .args(["-a", "127.0.0.1", "-p", "-1", "--ports_file_dir"])
            .arg(&ports_dir)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let client = tokio::time::timeout(WAIT, async {
            loop {
                if let Some(url) = bound_url(&ports_dir) {
                    if let Ok(client) = async_nats::connect(url).await {
                        break client;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("nats-server accepts connections");
        let stream = with_domain(client.clone(), HUB_DOMAIN)
            .create_stream(stream::Config {
                name: HUB_ROOMS_STREAM.into(),
                subjects: vec![HUB_ROOMS_SUBJECT.into()],
                allow_direct: true,
                ..Default::default()
            })
            .await
            .unwrap();
        Self {
            _server: child,
            stream,
            rooms: NatsRoomHub::connect(client).await.unwrap(),
            vault: Vault::new(),
            codec: RoomHubCodec::default(),
        }
    }

    async fn publish(&self, store: &AlfonsoCoreStore) {
        while publish_room_head(store, &self.rooms, &self.vault, &self.codec, 80_001)
            .await
            .unwrap()
            || room_reseed_tick(store, &self.rooms, 80_000).await.unwrap()
        {}
    }

    /// Run the production reader until the store holds the hub's last message
    /// and the hub has the confirmation.
    async fn read_all(&self, store: &AlfonsoCoreStore, box_id: &str) {
        let head = self
            .rooms
            .subject_head(&hub_room_subject(ROOM).unwrap(), false)
            .await
            .unwrap()
            .unwrap()
            .stream_seq;
        let deliver = format!("ckdel.{box_id}.rooms");
        tokio::select! {
            result = run_consumer(store, &self.rooms, &self.vault, box_id, &deliver, &NoSessions, || {}) => {
                panic!("the room reader stopped: {result:?}")
            }
            reached = tokio::time::timeout(WAIT, async {
                while store.hub_room_checkpoint().unwrap() < head || self.confirmed(box_id).await < head {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }) => reached.expect("the hub never sent the store the messages it lacks"),
        }
    }

    async fn confirmed(&self, box_id: &str) -> u64 {
        self.stream
            .consumer_info(format!("rooms_{box_id}"))
            .await
            .unwrap()
            .ack_floor
            .stream_sequence
    }
}

fn bound_url(ports_dir: &Path) -> Option<String> {
    std::fs::read_dir(ports_dir)
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read(entry.path()).ok())
        .filter_map(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .find_map(|ports| ports["nats"][0].as_str().map(str::to_owned))
}

#[tokio::test]
async fn a_restored_store_reads_again_what_the_hub_already_had_confirmed() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let hub = LiveHub::start(dir.path()).await;
    let origin = Database::new(&dir, "restore-origin").open(BOX);
    let copy_db = Database::new(&dir, "restore-copy");
    let copy = copy_db.open(REPLICA);
    channel(&origin, ROOM, None, vec![]);
    hub.publish(&origin).await;
    hub.read_all(&origin, BOX).await;
    let post = |text: &str, now| pending_id(post_at_fence(&origin, ROOM, text, now));
    post("before the backup", 100_001);
    hub.publish(&origin).await;
    hub.read_all(&copy, REPLICA).await;

    // Take the backup while no store writes, with the log merged into the file.
    drop(copy);
    let busy: i64 = copy_db
        .sql
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    let backup = dir.path().join("restored.db");
    std::fs::copy(dir.path().join("restore-copy.db"), &backup).unwrap();

    let copy = copy_db.open(REPLICA);
    post("after the backup", 100_002);
    post("last one", 100_003);
    hub.publish(&origin).await;
    hub.read_all(&copy, REPLICA).await;
    drop(copy);

    let restored_db = Database {
        descriptor: prefrontal_core_store::dev_descriptor(
            "restore-copy",
            backup.display().to_string(),
        ),
        sql: Connection::open(&backup).unwrap(),
    };
    let restored = restored_db.open(REPLICA);
    assert!(restored.hub_room_checkpoint().unwrap() < hub.confirmed(REPLICA).await);
    hub.read_all(&restored, REPLICA).await;
    hub.read_all(&origin, BOX).await;
    assert_eq!(restored_db.mode(ROOM), "hub");
    assert_eq!(transcript(&restored, ROOM), transcript(&origin, ROOM));
}
