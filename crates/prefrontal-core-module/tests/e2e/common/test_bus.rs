//! A loopback nats-server for the real-daemon rig.
//!
//! Core delivers room events only from its durable on the ROOM stream, and
//! production core gets its bus credential from ck-bus, which this rig does not
//! run. So the rig starts nats-server itself, creates the ROOM stream and core's
//! `m_prefrontal` durable the way ck-bus provisions them, and points the
//! debug-built core module at it through `PREFRONTAL_CORE_TEST_BUS_URL`.
//!
//! The same server stands in for the computer's shared rooms hub: it runs with
//! the hub's JetStream domain and holds the HUB_ROOMS stream, and debug core
//! on the test bus serves rooms from it, so room creates are accepted.
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::stream::DiscardPolicy;
use cortexkit_bus_naming::federation::{hub_rooms_stream, HUB_DOMAIN};
use cortexkit_bus_naming::{
    event_consumer_specs, shipped_streams, AccountNames, DiscardPolicy as NamingDiscard,
};
use prefrontal_bus_rig::ServerDiscovery;
use prefrontal_test_support::{TestDaemon, TestDaemonCommand};
use serde_json::{json, Value};

/// The account the rig's core announces under; any name in the account lexicon works.
pub const TEST_BUS_ACCT: &str = "box_e2e";

pub struct TestBus {
    _server: TestDaemon,
    pub url: String,
}

impl TestBus {
    /// Module environment that points core at this server.
    fn module_env(&self) -> Value {
        json!({
            "PREFRONTAL_CORE_TEST_BUS_URL": self.url,
            "PREFRONTAL_CORE_TEST_BUS_ACCT": TEST_BUS_ACCT,
        })
    }

    /// Add `module_env` to a module's environment object.
    pub fn add_module_env(&self, env: &mut Value) {
        for (key, value) in self.module_env().as_object().unwrap() {
            env[key] = value.clone();
        }
    }
}

/// Start the server under `rig` and provision the ROOM stream and core's durable.
/// Panics when no usable nats-server exists: without one, room delivery cannot
/// run and every room delivery assertion would fail for an unrelated reason.
pub async fn start(rig: &Path) -> TestBus {
    let server = match ServerDiscovery::discover() {
        ServerDiscovery::Available(server) => server,
        ServerDiscovery::Skipped(skip) => panic!(
            "the e2e rig needs nats-server for room delivery and none is usable ({}{}); \
             looked at $CK_NATS_SERVER_BIN, then `nats-server` on PATH={}",
            skip.reason,
            skip.observed_version
                .map(|version| format!(", found {version}"))
                .unwrap_or_default(),
            std::env::var("PATH").unwrap_or_default()
        ),
    };
    let store_dir = rig.join("nats");
    std::fs::create_dir_all(&store_dir).unwrap();
    let ports_dir = rig.join("nats-ports");
    std::fs::create_dir_all(&ports_dir).unwrap();
    // The JetStream domain has no command-line flag. Core reaches the shared
    // rooms hub through the hub domain's API prefix, so this one server also
    // answers as the hub; the account's plain API prefix keeps working.
    let config = rig.join("nats.conf");
    std::fs::write(
        &config,
        format!(
            "jetstream {{\n  store_dir: {}\n  domain: {}\n}}\n",
            serde_json::to_string(&store_dir.to_string_lossy()).unwrap(),
            HUB_DOMAIN
        ),
    )
    .unwrap();
    let child = TestDaemonCommand::new(&server.binary, rig)
        .env("PREFRONTAL_TEST_DAEMON_PID_FILE", rig.join("nats.pid"))
        .arg("-c")
        .arg(&config)
        // NATS binds port zero itself when given -1. Keep that listener open;
        // probing a free port and releasing it lets parallel rigs steal it.
        .args(["-a", "127.0.0.1", "-p", "-1", "--ports_file_dir"])
        .arg(&ports_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", server.binary.display()));
    let url = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for entry in std::fs::read_dir(&ports_dir).unwrap().flatten() {
                if entry.path().extension().is_some_and(|ext| ext == "ports") {
                    if let Ok(bytes) = std::fs::read(entry.path()) {
                        if let Ok(ports) = serde_json::from_slice::<Value>(&bytes) {
                            if let Some(url) = ports["nats"][0].as_str() {
                                return url.to_owned();
                            }
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("nats-server publishes its bound client port");
    let client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = async_nats::connect(&url).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("nats-server accepts connections");
    let names = AccountNames::derive(TEST_BUS_ACCT).unwrap();
    let room = shipped_streams(&names)
        .into_iter()
        .find(|stream| stream.name == names.streams().room)
        .expect("the naming crate ships a ROOM stream");
    let jetstream = async_nats::jetstream::new(client);
    // Debug core provisions each test agent's three durables as agents appear;
    // the rig owns the streams. No test connects to the operator's bus.
    for agent_stream in shipped_streams(&names).into_iter().filter(|stream| {
        [
            &names.streams().wake,
            &names.streams().peer,
            &names.streams().effect,
        ]
        .contains(&&stream.name)
    }) {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: agent_stream.name,
                subjects: agent_stream.subjects,
                max_age: agent_stream.max_age,
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .expect("create the agent stream");
    }
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: room.name.clone(),
            subjects: room.subjects.clone(),
            max_age: room.max_age,
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .expect("create the ROOM stream");
    stream
        .create_consumer(pull::Config {
            durable_name: Some(
                AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap(),
            ),
            filter_subject: names.room_binding(),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create core's ROOM durable");
    // Nothing publishes run events in the rig, so short calls take the
    // attached-but-silent path: a three-second grace, then two-second polls.
    let core_durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
    let core_reader = event_consumer_specs(&names)
        .expect("the naming crate's event-reader table is valid")
        .into_iter()
        .find(|spec| spec.consumer.durable == core_durable)
        .expect("the naming crate lists core's EVENT durable");
    let mut event_filters = core_reader.consumer.filter_subjects;
    let plugin_access = names
        .event_subject("plexus", "plugin_access_changed", 1)
        .unwrap();
    if !event_filters.contains(&plugin_access) {
        event_filters.push(plugin_access);
    }
    let event = shipped_streams(&names)
        .into_iter()
        .find(|stream| stream.name == names.streams().event)
        .expect("the naming crate ships an EVENT stream");
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: event.name,
            subjects: event.subjects,
            max_age: event.max_age,
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .expect("create the EVENT stream")
        .create_consumer(pull::Config {
            durable_name: Some(core_durable),
            filter_subjects: event_filters,
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create core's EVENT durable");
    create_hub_rooms(&jetstream).await;
    TestBus {
        _server: child,
        url,
    }
}

/// Create the shared rooms hub's HUB_ROOMS stream from the naming crate's hub
/// spec, through the hub domain, as the hub's bootstrap provisions it. Debug
/// core serves rooms from it whenever it runs on this test bus, so room
/// creates are accepted and their echo arrives.
async fn create_hub_rooms(jetstream: &async_nats::jetstream::Context) {
    let spec = hub_rooms_stream();
    let stream = &spec.stream;
    let hub = async_nats::jetstream::with_domain(jetstream.client(), HUB_DOMAIN);
    let mut config = async_nats::jetstream::stream::Config {
        name: stream.name.clone(),
        subjects: stream.subjects.clone(),
        max_age: stream.max_age,
        discard: match stream.discard {
            NamingDiscard::Old => DiscardPolicy::Old,
            NamingDiscard::New => DiscardPolicy::New,
        },
        allow_direct: spec.allow_direct,
        allow_rollup: spec.allow_rollup_hdrs,
        deny_delete: spec.deny_delete,
        ..Default::default()
    };
    if stream.max_bytes != 0 {
        config.max_bytes = i64::try_from(stream.max_bytes).unwrap();
    }
    if let Some(cap) = stream.max_consumers {
        config.max_consumers = cap;
    }
    if let Some(cap) = stream.max_msgs_per_subject {
        config.max_messages_per_subject = cap;
    }
    if let Some(cap) = stream.max_message_size {
        config.max_message_size = cap;
    }
    if let Some(window) = stream.duplicate_window {
        config.duplicate_window = window;
    }
    hub.create_stream(config)
        .await
        .expect("create the hub's HUB_ROOMS stream");
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_bus_naming::federation::HUB_ROOMS_STREAM;

    #[tokio::test]
    async fn parallel_buses_own_listeners_and_stores() {
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..8 {
            tasks.spawn(async {
                let rig = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
                let bus = start(rig.path()).await;
                (rig, bus)
            });
        }
        let mut buses = Vec::new();
        while let Some(result) = tasks.join_next().await {
            buses.push(result.unwrap());
        }
        let urls: std::collections::HashSet<_> = buses.iter().map(|(_, bus)| &bus.url).collect();
        assert_eq!(urls.len(), 8, "each live bus must own a different listener");
        for (rig, bus) in &buses {
            assert!(rig.path().join("nats").is_dir());
            let client = async_nats::connect(&bus.url).await.unwrap();
            let js = async_nats::jetstream::new(client);
            let names = AccountNames::derive(TEST_BUS_ACCT).unwrap();
            let mut stream = js.get_stream(&names.streams().room).await.unwrap();
            assert_eq!(stream.info().await.unwrap().state.messages, 0);
            let hub = async_nats::jetstream::with_domain(js.client(), HUB_DOMAIN);
            let mut rooms = hub.get_stream(HUB_ROOMS_STREAM).await.unwrap();
            assert!(rooms.info().await.unwrap().config.allow_direct);
        }
    }
}
