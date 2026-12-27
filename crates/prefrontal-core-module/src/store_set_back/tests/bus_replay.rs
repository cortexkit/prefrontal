use super::*;
use crate::bus::{broca_run_events, event_cursor, event_readers};
use async_nats::jetstream::{
    self,
    consumer::{pull, AckPolicy, DeliverPolicy},
};
use cortexkit_bus_naming::{federation_consumer_specs, AccountNames};
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use cortexkit_bus_trait::{ContentDigest, StreamCursor};
use prefrontal_core_store::{bus_outbox::canonical_body_bytes, fed_handoff::INBOX_FAMILY};
use serde_json::{json, Value};
use std::sync::atomic::AtomicBool;

const ORIGIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const RECEIVER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const AGENT: &str = "agent_1234";

struct BrokerRewind {
    bus: BusClient,
    url: String,
    calls: Mutex<Vec<(ReaderStream, u64)>>,
    hold_event: AtomicBool,
    event_entered: tokio::sync::Notify,
    release_event: tokio::sync::Notify,
}

impl BrokerRewind {
    fn stream(&self, stream: ReaderStream) -> &str {
        let streams = self.bus.account.streams();
        match stream {
            ReaderStream::Peer => &streams.peer,
            ReaderStream::Wake => &streams.wake,
            ReaderStream::Event => &streams.event,
        }
    }

    fn jetstream(&self) -> jetstream::Context {
        jetstream::new(self.bus.connection.client())
    }
}

// The rig owns the NATS server; only ckbus's management route is substituted.
impl RewindRoute for Arc<BrokerRewind> {
    async fn declared(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> Result<RewindReply, RewindError> {
        self.calls.lock().unwrap().push((stream, after_seq));
        if stream == ReaderStream::Event && self.hold_event.swap(false, Ordering::SeqCst) {
            self.event_entered.notify_one();
            self.release_event.notified().await;
        }
        let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
        let stream = self
            .jetstream()
            .get_stream(self.stream(stream))
            .await
            .unwrap();
        let info = stream.consumer_info(&durable).await.unwrap();
        let previous_ack_floor = Some(info.ack_floor.stream_sequence);
        assert!(previous_ack_floor.unwrap() > after_seq);
        stream.delete_consumer(&durable).await.unwrap();
        stream
            .create_consumer(pull::Config {
                durable_name: Some(durable),
                filter_subject: info.config.filter_subject,
                ack_policy: AckPolicy::Explicit,
                deliver_policy: DeliverPolicy::ByStartSequence {
                    start_sequence: after_seq + 1,
                },
                ..Default::default()
            })
            .await
            .unwrap();
        Ok(RewindReply {
            outcome: "rewound".into(),
            previous_ack_floor,
            from_seq: Some(after_seq + 1),
            lost: false,
        })
    }
}

async fn start_bus(dir: &Path) -> (tokio::process::Child, Arc<BrokerRewind>) {
    use prefrontal_bus_rig::ServerDiscovery;
    let server = match ServerDiscovery::discover() {
        ServerDiscovery::Available(server) => server,
        ServerDiscovery::Skipped(skip) => {
            panic!("reader recovery needs nats-server: {}", skip.reason)
        }
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let child = prefrontal_process::AsyncCommand::new(server.binary)
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(dir.join("nats"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let url = format!("nats://127.0.0.1:{port}");
    let connection = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(connection) = NatsConnection::connect(
                &url,
                async_nats::ConnectOptions::new().max_reconnects(0),
                ConnectConfig::new("UPREFRONTALTESTBUS").unwrap(),
            )
            .await
            {
                break connection;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let account = AccountNames::derive(&format!("box_{RECEIVER}")).unwrap();
    let route = Arc::new(BrokerRewind {
        bus: BusClient {
            connection,
            account,
        },
        calls: Mutex::default(),
        url,
        hold_event: AtomicBool::default(),
        event_entered: tokio::sync::Notify::new(),
        release_event: tokio::sync::Notify::new(),
    });
    (child, route)
}

async fn create_reader(route: &BrokerRewind, stream: ReaderStream, subjects: Vec<String>) {
    create_stream_with_reader(route, route.stream(stream), subjects).await;
}

async fn create_stream_with_reader(route: &BrokerRewind, stream: &str, subjects: Vec<String>) {
    let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
    let stream = route
        .jetstream()
        .create_stream(jetstream::stream::Config {
            name: stream.into(),
            subjects,
            ..Default::default()
        })
        .await
        .unwrap();
    stream
        .create_consumer(pull::Config {
            durable_name: Some(durable),
            ack_policy: AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn publish(route: &BrokerRewind, subject: String, value: Value) -> u64 {
    let body = canonical_body_bytes(&value).unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(
        "Ck-Content-Digest",
        ContentDigest::of_bytes(&body).to_string(),
    );
    route
        .jetstream()
        .publish_with_headers(subject, headers, body.into())
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence
}

async fn event_cursor(route: &BrokerRewind) -> event_cursor::NatsEventCursor {
    event_cursor::NatsEventCursor::bind(
        route.jetstream(),
        route.stream(ReaderStream::Event),
        event_cursor::core_event_filter(&route.bus.account).unwrap(),
    )
    .await
    .unwrap()
}

async fn read_event(
    route: &BrokerRewind,
    cursor: &mut event_cursor::NatsEventCursor,
    manager: &Arc<ManagerRuntime>,
) {
    let readers = event_readers::Readers {
        handler: manager.clone(),
        cadence: Arc::default(),
    };
    broca_run_events::consume_routed(
        cursor,
        &broca_run_events::BrocaRunEvents::default(),
        None,
        Some(&readers),
        &route.bus.account,
    )
    .await
    .unwrap();
}

async fn wait_floor(route: &BrokerRewind, reader: ReaderStream, sequence: u64) {
    let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
    let stream = route
        .jetstream()
        .get_stream(route.stream(reader))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if stream
                .consumer_info(&durable)
                .await
                .unwrap()
                .ack_floor
                .stream_sequence
                == sequence
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} did not confirm {sequence}", reader.as_str()));
}

fn wake_reader(route: &BrokerRewind, store: Arc<AlfonsoCoreStore>) -> tokio::task::JoinHandle<()> {
    let names = &route.bus.account;
    let spec = federation_consumer_specs(names, prefrontal_core::MODULE_ID)
        .unwrap()
        .into_iter()
        .find(|spec| spec.consumer.stream == route.stream(ReaderStream::Wake))
        .unwrap();
    tokio::spawn(prefrontal_base::bus::handoff::read_loop(
        route.jetstream(),
        store,
        names.account().into(),
        spec.consumer,
        Arc::new(AtomicBool::new(false)),
    ))
}

fn notice_counts(store: &AlfonsoCoreStore) -> (i64, i64) {
    store
        .with_board_write_for_test(|conn| {
            let count = |family| {
                conn.query_row(
                    "SELECT count(*) FROM inbox_item WHERE family=?1",
                    [family],
                    |row| row.get(0),
                )
            };
            Ok((count("flow_owner_notice")?, count(INBOX_FAMILY)?))
        })
        .unwrap()
}

fn copy_state(seq: u64, state: &str) -> Value {
    json!({"agent_id": AGENT, "package": "package", "flow_id": "flow", "seq": seq, "state": state})
}

#[tokio::test]
async fn a_restored_store_reads_the_confirmed_handoff_and_automation_notice_once() {
    let dir = ScratchDir::new("bus-rewind-replay");
    let (_server, route) = start_bus(&dir).await;
    let account = &route.bus.account;
    std::env::set_var("PREFRONTAL_CORE_TEST_BUS_URL", &route.url);
    std::env::set_var("PREFRONTAL_CORE_TEST_BUS_ACCT", account.account());
    let owner_subject = account
        .event_subject("basal", "flow_owner_notice", 1)
        .unwrap();
    let copy_subject = account
        .event_subject("basal", "flow_copy_changed", 1)
        .unwrap();
    let wake_subject = format!("ck.{}.wake.fed.{ORIGIN}.{AGENT}.handoff", account.account());
    create_reader(
        &route,
        ReaderStream::Event,
        vec![owner_subject.clone(), copy_subject.clone()],
    )
    .await;
    create_reader(&route, ReaderStream::Wake, vec![wake_subject.clone()]).await;
    create_stream_with_reader(
        &route,
        &account.streams().room,
        vec![account.room_binding()],
    )
    .await;

    let current = Arc::new(open_store(&dir));
    current
        .register_inbox_test_head(AGENT, "opencode", AGENT)
        .unwrap();
    current
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: AGENT.into(),
            status: "held_here".into(),
            holder: Some("fixture".into()),
            holder_box: Some(RECEIVER.into()),
            holder_name: None,
            epoch: 1,
            observed_at_ms: T0,
        })
        .unwrap();
    current.set_entorhinal_residence_current(true);
    let manager = manager_for(&current, &dir);
    let mut cursor = event_cursor(&route).await;
    let first = start(&current, &dir, None, Some(RECEIVER), T0).unwrap();
    publish(&route, copy_subject.clone(), copy_state(20, "ensured")).await;
    read_event(&route, &mut cursor, &manager).await;
    wait_floor(&route, ReaderStream::Event, 1).await;
    note(&first.clock, &current, Some(&route.bus), &|| T0)
        .await
        .unwrap();
    let saved = [(ReaderStream::Wake, 0), (ReaderStream::Event, 1)];
    assert_eq!(current.bus_reader_positions().unwrap(), saved);
    let without_notices = copy_rewind_store(&dir);

    let notice = |id, flow| {
        json!({
            "notice_id": id, "flow_id": flow, "version": 1,
            "kind": "failing", "consecutive_failures": 1, "error_kind": "script",
            "phase": "script", "failing_since_ms": T0, "at_ms": T0, "run_id": "run",
            "owner": {"kind": "agent", "agent_id": AGENT}
        })
    };
    publish(
        &route,
        owner_subject.clone(),
        notice("flow:episode:failing", "flow"),
    )
    .await;
    read_event(&route, &mut cursor, &manager).await;
    wait_floor(&route, ReaderStream::Event, 2).await;
    publish(&route, copy_subject, copy_state(10, "pending")).await;
    assert_eq!(cursor.next().await.unwrap().unwrap().stream_seq, 3);

    let handoff = wake_reader(&route, current.clone());
    publish(
        &route,
        wake_subject,
        json!({
            "v": 1, "delivery_id": "handoff", "agent_id": AGENT, "gen": 1, "family": "wake",
            "sender": null, "item": {"kind": "worker_completion", "attention": "ride",
            "text": "Worker finished", "created_at_ms": T0}
        }),
    )
    .await;
    wait_floor(&route, ReaderStream::Wake, 1).await;
    handoff.abort();
    handoff.await.unwrap_err();
    drop(cursor);
    assert_eq!(notice_counts(&current), (1, 1));
    assert_eq!(current.bus_reader_positions().unwrap(), saved);
    let with_notices = copy_rewind_store(&dir);

    let changes = || {
        current
            .with_board_write_for_test(|conn| Ok(conn.total_changes()))
            .unwrap()
    };
    let before = changes();
    note(&first.clock, &current, Some(&route.bus), &|| T0 + HOUR)
        .await
        .unwrap();
    assert_eq!(
        changes() - before,
        3,
        "two changed positions and one clock write"
    );
    assert_eq!(
        current.bus_reader_positions().unwrap(),
        [(ReaderStream::Wake, 1), (ReaderStream::Event, 2)]
    );
    note(&first.clock, &current, Some(&route.bus), &|| T0 + HOUR + 1)
        .await
        .unwrap();
    assert_eq!(
        changes() - before,
        3,
        "unchanged positions do not write again"
    );

    assert_eq!(notice_counts(&without_notices), (0, 0));
    assert_eq!(notice_counts(&with_notices), (1, 1));
    for (i, store) in [without_notices, with_notices].into_iter().enumerate() {
        let store = Arc::new(store);
        store.set_entorhinal_residence_current(true);
        let now = T0 + (i as i64 + 2) * HOUR;
        let started = start(&store, &dir, None, Some(RECEIVER), now).unwrap();
        assert!(started.clock.went_back().is_some());
        let manager = manager_for(&store, &dir);
        let (reader_bus, reader_connection) = watch::channel(None);
        let repair = tokio::spawn(run(
            manager.clone(),
            store.clone(),
            started,
            reader_connection,
            move || now,
        ));
        let health: crate::bus::health::SharedHealth = Arc::default();
        if i == 0 {
            route.hold_event.store(true, Ordering::SeqCst);
        }
        let readers = crate::bus::start_with_rewind(
            store.clone(),
            manager.clone(),
            dir.join("conn.json"),
            health.clone(),
            reader_bus,
            route.clone(),
        );
        if i == 0 {
            tokio::time::timeout(Duration::from_secs(3), async {
                route.event_entered.notified().await;
                while !health.lock().unwrap().room_consumer.consuming {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("ROOM starts while EVENT's rewind is held");
            publish(
                &route,
                owner_subject.clone(),
                notice("another-flow:episode:failing", "another-flow"),
            )
            .await;
            tokio::time::timeout(Duration::from_secs(3), async {
                while notice_counts(&store).1 == 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("WAKE can replay while EVENT's rewind is held");
            let event = route
                .jetstream()
                .get_stream(route.stream(ReaderStream::Event))
                .await
                .unwrap();
            let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(
                event
                    .consumer_info(&durable)
                    .await
                    .unwrap()
                    .delivered
                    .stream_sequence,
                3,
                "the newly published event must still be unread while rewind is held"
            );
            assert_eq!(notice_counts(&store), (0, 1));
            route.release_event.notify_one();
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while !store.pending_bus_reader_rewinds().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both rewinds finish");
        wait_floor(&route, ReaderStream::Event, 4).await;
        wait_floor(&route, ReaderStream::Wake, 1).await;
        assert_eq!(notice_counts(&store), (2, 1));
        let copy: (i64, String) = store.with_board_write_for_test(|conn| conn.query_row(
            "SELECT seq, state FROM agent_catalog_flow_copy WHERE agent_id=?1 AND package='package'",
            [AGENT], |row| Ok((row.get(0)?, row.get(1)?)),
        )).unwrap();
        assert_eq!(copy, (20, "ensured".into()));
        for task in [repair, readers] {
            task.abort();
            task.await.unwrap_err();
        }
    }
    let calls = route.calls.lock().unwrap();
    for saved in saved {
        assert_eq!(calls.iter().filter(|call| **call == saved).count(), 2);
    }
    assert_eq!(calls.len(), 4);
}
