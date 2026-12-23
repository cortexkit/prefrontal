use std::time::Duration;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use prefrontal_base::log_capture::LogCapture;
use prefrontal_core_module::bus::event_readers::{
    EventReader, PluginAccessChange, PluginAccessState,
};
use prefrontal_core_module::bus::watch_ability_access_hints_for_tests;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{timeout, Instant};
use tracing::instrument::WithSubscriber;

use super::*;

const CEREBELLUM_SUBJECT: &str = "ck.box_test.live.cerebellum.ability_access_changed.v1";

struct HintBroker {
    task: JoinHandle<()>,
    subscriptions: mpsc::UnboundedReceiver<Instant>,
}

impl Drop for HintBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl HintBroker {
    async fn start(subject: &'static str) -> (Self, NatsConnection) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("nats://{}", listener.local_addr().unwrap());
        let (seen, subscriptions) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (read, mut write) = socket.into_split();
            write
                .write_all(b"INFO {\"headers\":true,\"max_payload\":1048576}\r\n")
                .await
                .unwrap();
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                let mut words = line.split_whitespace();
                match words.next() {
                    Some("PING") => write.write_all(b"PONG\r\n").await.unwrap(),
                    Some("SUB") => {
                        assert_eq!(words.next(), Some(subject));
                        assert!(words.next().is_some());
                        assert!(words.next().is_none());
                        seen.send(Instant::now()).unwrap();
                        let reply = format!(
                            "-ERR 'Permissions Violation for Subscription to \"{subject}\"'\r\n"
                        );
                        write.write_all(reply.as_bytes()).await.unwrap();
                    }
                    Some("CONNECT" | "UNSUB") => {}
                    _ => panic!("unexpected NATS command: {line}"),
                }
            }
        });
        let broker = Self {
            task,
            subscriptions,
        };
        let connection = NatsConnection::connect(
            url.as_str(),
            async_nats::ConnectOptions::new().connection_timeout(Duration::from_secs(2)),
            ConnectConfig::new("UPREFRONTALTESTBUS").unwrap(),
        )
        .await
        .unwrap();
        (broker, connection)
    }

    async fn next_subscribe(&mut self) -> Instant {
        timeout(Duration::from_secs(3), self.subscriptions.recv())
            .await
            .expect("watcher did not attempt the subscription")
            .expect("broker stopped before seeing a subscription")
    }
}

#[tokio::test]
async fn refused_ability_access_hint_leaves_watcher_running_and_retries_with_backoff() {
    let fixture = Fixture::new();
    let (broker, connection) = HintBroker::start(CEREBELLUM_SUBJECT).await;
    let account = AccountNames::derive("box_test").unwrap();
    assert_refusal_retries(
        broker,
        watch_ability_access_hints_for_tests(connection, account, fixture.relay.store.clone()),
    )
    .await;
}

async fn assert_refusal_retries(
    mut broker: HintBroker,
    watch: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let logs = LogCapture::default();
    let watcher = tokio::spawn(watch.with_subscriber(logs.clone()));

    let first = broker.next_subscribe().await;
    let second = broker.next_subscribe().await;
    let third = broker.next_subscribe().await;
    // Jitter can shorten the 250ms and 500ms reconnect delays by at most 20%.
    assert!(second - first >= Duration::from_millis(200));
    assert!(third - second >= Duration::from_millis(400));
    let refusals: Vec<_> = logs
        .entries()
        .into_iter()
        .filter(|(_, fields)| fields.contains("Permissions Violation for Subscription"))
        .collect();
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].0, tracing::Level::INFO);
    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn delivered_plugin_access_event_wakes_an_open_configuration_watch() {
    let fixture = Fixture::new();
    let _catalog = use_configuration_fixture(true);
    let started = hire_cases::capture(
        &fixture,
        &mut Samples::new(),
        "plexus-hint-hire",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params("plexus-hint-hire", json!({"project_id": PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let agent = started["agent_id"].as_str().unwrap();
    let mut module = ModuleHarness::start(|_| fixture.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "plexus-hint-desktop",
        ))
        .await;
    let request = super::super::super::request(WATCH, json!({"agentId": agent}));
    let corr = module
        .send_request(desktop, serde_json::to_vec(&request).unwrap())
        .await;
    assert_eq!(
        app_reads::watch_frame(&mut module, desktop, corr).await,
        json!({"kind":"resync", "agentId":agent, "revision":1})
    );

    fixture
        .manager()
        .plugin_access_changed(PluginAccessChange {
            agent_id: agent.into(),
            package: "@cortexkit/plugin-notion".into(),
            state: PluginAccessState::Granted,
            grant_instance: None,
            cause: None,
            title: None,
            summary: None,
            request: None,
            message_id: "old-plugin-access-event".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        app_reads::watch_frame(&mut module, desktop, corr).await,
        json!({"kind":"changed", "agentId":agent, "revision":1})
    );
}
