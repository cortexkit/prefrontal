use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use prefrontal_bus_rig::ServerDiscovery;
use prefrontal_core_module::bus::publisher::{
    drain_one_with_retries, FamilyRetries, NatsPublisher,
};
use prefrontal_core_store::{
    bus_outbox::{write_outbox, OutboxRow},
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore,
};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Duration};

async fn start_bus(root: &Path) -> (tokio::process::Child, async_nats::jetstream::Context) {
    let (child, client, _) = start_bus_with_config(root, None).await;
    (child, async_nats::jetstream::new(client))
}

async fn start_bus_with_config(
    root: &Path,
    config: Option<&Path>,
) -> (tokio::process::Child, async_nats::Client, String) {
    let binary = match ServerDiscovery::discover() {
        ServerDiscovery::Available(server) => server.binary,
        ServerDiscovery::Skipped(reason) => {
            panic!("real NATS coverage required: {}", reason.reason)
        }
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut command = tokio::process::Command::new(binary);
    command
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(root);
    if let Some(config) = config {
        command.arg("-c").arg(config);
    }
    let child = command
        .kill_on_drop(true)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("nats://127.0.0.1:{port}");
    let client = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let options = if config.is_some() {
                async_nats::ConnectOptions::with_user_and_password("admin".into(), "test".into())
            } else {
                async_nats::ConnectOptions::new()
            };
            if let Ok(client) = options.connect(url.as_str()).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    (child, client, url)
}

async fn bus_watch_connection(url: &str) -> NatsConnection {
    NatsConnection::connect(
        url,
        async_nats::ConnectOptions::new(),
        ConnectConfig::new("UTEST").unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn entorhinal_watch_ignores_retained_values_and_unverified_deliveries() {
    use futures_util::{FutureExt, StreamExt};
    use prefrontal_core_module::bus::entorhinal_changes::{self, Changes};

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, client, url) = start_bus_with_config(root.path(), None).await;
    let js = async_nats::jetstream::new(client.clone());
    let connection = bus_watch_connection(&url).await;
    let account = AccountNames::derive("entorhinal_watch_test").unwrap();
    let bucket = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: account.module_bucket_name("entorhinal", "changes").unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    for key in ["agents", "profile", "registry"] {
        bucket.put(key, "retained".into()).await.unwrap();
    }
    bucket.delete("profile").await.unwrap();
    let changes = Arc::new(Changes::default());
    let registry = changes.registry();
    let profile = changes.profile();
    let registry_changed = registry.changed();
    let profile_changed = profile.changed();
    let watch = entorhinal_changes::spawn(connection.clone(), &account, Arc::clone(&changes));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(registry_changed.notified(), profile_changed.notified());
    })
    .await
    .unwrap();

    // Preexisting values must neither wake an extra read nor enable a backstop.
    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(7), async {
        tokio::join!(registry.wait(), profile.wait());
    })
    .await
    .expect("retained keys must leave both five-second timers running");
    assert!(started.elapsed() >= Duration::from_secs(5));

    // Send plain NATS traffic on the test watch inbox, without a KV origin.
    let stream = js.get_stream(&bucket.stream_name).await.unwrap();
    let consumer = stream.consumers().next().await.unwrap().unwrap();
    let inbox = consumer.config.deliver_subject.unwrap();
    client
        .publish(inbox, "not a KV change".into())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while connection.forged_deliveries_dropped() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the watch must discard the unverified delivery");
    assert!(registry_changed.notified().now_or_never().is_none());
    assert!(profile_changed.notified().now_or_never().is_none());

    bucket.put("agents", "changed".into()).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(100), async {
        tokio::select! {
            _ = registry_changed.notified() => {},
            _ = profile_changed.notified() => {},
        }
    })
    .await
    .is_err());

    bucket.put("registry", "changed".into()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), registry_changed.notified())
        .await
        .unwrap();
    let (registry_wait, profile_wait) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(7), registry.wait()),
        tokio::time::timeout(Duration::from_secs(7), profile.wait()),
    );
    assert!(
        registry_wait.is_err(),
        "only a live registry edit enables its backstop"
    );
    profile_wait.expect("registry edits must not slow profile polling");

    drop(watch);
    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(7), async {
        tokio::join!(registry.wait(), profile.wait());
    })
    .await
    .expect("connection teardown restores both five-second timers");
    assert!(started.elapsed() >= Duration::from_secs(5));
    let watch = entorhinal_changes::spawn(connection, &account, changes);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(registry_changed.notified(), profile_changed.notified());
    })
    .await
    .unwrap();
    drop(watch);
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn entorhinal_watch_bucket_reset_reopens_and_wakes_each_refresh_once() {
    use prefrontal_core_module::bus::entorhinal_changes::{self, Changes};

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, client, url) = start_bus_with_config(root.path(), None).await;
    let js = async_nats::jetstream::new(client);
    let connection = bus_watch_connection(&url).await;
    let account = AccountNames::derive("entorhinal_reset_test").unwrap();
    let config = async_nats::jetstream::kv::Config {
        bucket: account.module_bucket_name("entorhinal", "changes").unwrap(),
        ..Default::default()
    };
    let bucket = js.create_key_value(config.clone()).await.unwrap();
    for key in ["registry", "profile"] {
        bucket.put(key, "old snapshot".into()).await.unwrap();
    }
    let changes = Arc::new(Changes::default());
    let registry = changes.registry().changed();
    let profile = changes.profile().changed();
    let watch = entorhinal_changes::spawn(connection, &account, changes);
    let both_refreshed = || async {
        tokio::join!(registry.notified(), profile.notified());
    };
    tokio::time::timeout(Duration::from_secs(5), both_refreshed())
        .await
        .unwrap();
    bucket
        .put("registry", "old live change".into())
        .await
        .unwrap();
    let old_revision = bucket
        .put("profile", "old live change".into())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), both_refreshed())
        .await
        .unwrap();

    js.delete_key_value(&config.bucket).await.unwrap();
    let replacement = js.create_key_value(config).await.unwrap();
    replacement
        .put("registry", "new snapshot".into())
        .await
        .unwrap();
    replacement.delete("profile").await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), both_refreshed())
        .await
        .expect("reopening the watch must wake both authoritative reads");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), async {
            tokio::select! {
                _ = registry.notified() => {},
                _ = profile.notified() => {},
            }
        })
        .await
        .is_err(),
        "the replacement snapshot must not trigger additional reads"
    );

    let new_revision = replacement
        .put("profile", "new live change".into())
        .await
        .unwrap();
    assert!(new_revision < old_revision);
    tokio::time::timeout(Duration::from_secs(5), profile.notified())
        .await
        .expect("the reopened watch must accept new revisions below the old bucket's");
    drop(watch);
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

fn store(root: &Path) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "outbox-foundation",
            root.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    )
}

fn row(family: &str, id: &str, body: Option<&str>) -> OutboxRow {
    OutboxRow {
        outbox_seq: 0,
        msg_id: id.into(),
        family: family.into(),
        subject: None,
        object_kind: family.into(),
        object_key: "a".into(),
        object_key2: None,
        context_json: None,
        payload_json: body.map(str::to_owned),
        created_at: 1,
        published_at: None,
        stream_seq: None,
        attempts: 0,
        last_error: None,
    }
}

#[tokio::test]
async fn all_payload_families_round_trip_exact_jcs_and_three_headers() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "FOUNDATION_EVENTS".into(),
            subjects: vec![prefrontal_core::module_name!("ck.box_test.event.", ".>").into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    let conn = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let account = AccountNames::derive("box_test").unwrap();
    let publisher = NatsPublisher(js);
    let body = r#"{"agent_id":"a","seq":2}"#;
    let mut retries = FamilyRetries::default();
    for (index, (family, kind, suffix)) in [
        ("board", "board_changed.v1", ""),
        ("agent", "agent_changed.v1", ""),
        ("flow_install", "flow_install_changed.v1", ""),
        ("route_fact", "route_fact.v1", ""),
        ("late_result", "late_result_ready.v1", ".broca"),
        ("attribution", "attribution_fact.v1", ""),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("{family}:roundtrip");
        write_outbox(&conn, &row(family, &id, Some(body))).unwrap();
        assert!(
            drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
                .await
                .unwrap()
        );
        let sent = store.bus_lookup(&id).unwrap().unwrap();
        assert_eq!(sent.published_at, Some(100));
        let message = stream.get_raw_message(index as u64 + 1).await.unwrap();
        assert_eq!(
            message.subject.as_str(),
            format!(
                "ck.box_test.event.{}.{kind}{suffix}",
                prefrontal_core::MODULE_ID
            )
        );
        assert_eq!(message.payload.as_ref(), body.as_bytes());
        assert_eq!(message.headers.iter().count(), 3);
        assert_eq!(message.headers.get("Nats-Msg-Id").unwrap().as_str(), id);
        assert_eq!(message.headers.get("Ck-Kind").unwrap().as_str(), kind);
        assert_eq!(
            message.headers.get("Ck-Content-Digest").unwrap().as_str(),
            format!("{:x}", Sha256::digest(body.as_bytes()))
        );
    }
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn event_readers_nats_cursor_keeps_owner_body_and_settles_bad_deliveries_before_broca() {
    use prefrontal_core_module::bus::{
        broca_run_events::{consume_routed, event_key, BrocaRunEvents},
        event_cursor::{core_event_filter, NatsEventCursor},
        event_readers::{EventReader, PluginAccessChange, ReadFailure, Readers},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Handler(AtomicUsize);
    #[async_trait::async_trait]
    impl EventReader for Handler {
        async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure> {
            assert_eq!(provider, "aft");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn flow_owner_notice(&self, params: serde_json::Value) -> Result<(), ReadFailure> {
            assert_eq!(params, serde_json::json!({}));
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn plugin_access_changed(
            &self,
            event: PluginAccessChange,
        ) -> Result<(), ReadFailure> {
            assert_eq!(event.agent_id, "agent_0000000000000001");
            assert_eq!(event.package, "@cortexkit/plugin-notion");
            assert!(event.grant_instance.is_none());
            assert_eq!(event.message_id, "<message-id>");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn catalog_changed(&self) -> Result<(), ReadFailure> {
            unreachable!()
        }
        async fn card_settled(&self) -> Result<(), ReadFailure> {
            unreachable!()
        }
    }
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let account = AccountNames::derive("reader_test").unwrap();
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "READER_EVENTS".into(),
            subjects: vec!["ck.reader_test.event.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let durable = AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap();
    let mut consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some(durable),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut cursor = NatsEventCursor::bind(
        js.clone(),
        "READER_EVENTS",
        core_event_filter(&account).unwrap(),
    )
    .await
    .unwrap();
    js.publish(
        account
            .event_subject_with_reader("aft", "late_result_ready", 1, prefrontal_core::MODULE_ID)
            .unwrap(),
        b"not json".as_slice().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    for (index, body, digest) in [
        (
            0,
            b"{}".as_slice(),
            Some(cortexkit_bus_trait::ContentDigest::of_bytes(b"{}").to_string()),
        ),
        (1, b"{}", None),
        (2, b"{}", Some("wrong".into())),
        (
            3,
            b"{ }",
            Some(cortexkit_bus_trait::ContentDigest::of_bytes(b"{ }").to_string()),
        ),
    ] {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Msg-Id", format!("owner:{index}").as_str());
        if let Some(digest) = digest {
            headers.insert("Ck-Content-Digest", digest.as_str());
        }
        js.publish_with_headers(
            account
                .event_subject("basal", "flow_owner_notice", 1)
                .unwrap(),
            headers,
            body.to_vec().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    }
    let capture: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/plugin-access-changed-v1/notice-publish.json"
    )))
    .unwrap();
    let payload: Vec<u8> = serde_json::from_value(capture["payload"].clone()).unwrap();
    let subject = account
        .event_subject("plexus", "plugin_access_changed", 1)
        .unwrap();
    let mut headers = async_nats::HeaderMap::new();
    for key in ["Ck-Content-Digest", "Nats-Msg-Id", "agent", "package"] {
        headers.insert(key, capture["headers"][key][0].as_str().unwrap());
    }
    js.publish_with_headers(subject.clone(), headers.clone(), payload.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    headers.insert("Nats-Msg-Id", "duplicate-agent-header");
    headers.append("agent", "agent_0000000000000002");
    js.publish_with_headers(subject, headers, payload.into())
        .await
        .unwrap()
        .await
        .unwrap();

    let subject = account.event_subject("broca", "run.started", 1).unwrap();
    let mut headers = async_nats::HeaderMap::new();
    for (key, value) in [
        ("kind", "run.started"),
        ("run_id", "run"),
        ("epoch", "epoch"),
        ("seq", "1"),
        ("session_ref", "0123456789abcdef0123456789abcdef"),
    ] {
        headers.insert(key, value);
    }
    headers.insert(
        "Nats-Msg-Id",
        event_key("epoch", "run", 1, &subject, None).as_str(),
    );
    headers.insert(
        "Ck-Content-Digest",
        cortexkit_bus_trait::ContentDigest::of_bytes(b"{}")
            .to_string()
            .as_str(),
    );
    js.publish_with_headers(subject, headers, b"".as_slice().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let handler = Arc::new(Handler(AtomicUsize::new(0)));
    let readers = Readers {
        handler: handler.clone(),
        cadence: Arc::default(),
    };
    let hub = BrocaRunEvents::default();
    for _ in 0..8 {
        assert!(
            consume_routed(&mut cursor, &hub, None, Some(&readers), &account)
                .await
                .unwrap()
        );
    }
    assert_eq!(
        handler.0.load(Ordering::SeqCst),
        3,
        "only the wake, exact JCS owner notice, and capture with singular headers were handled"
    );
    assert_eq!(hub.health()["applied"], 1);
    let info = consumer.info().await.unwrap();
    assert_eq!((info.num_pending, info.num_ack_pending), (0, 0));
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

async fn test_bus_broad_durable(
    js: &async_nats::jetstream::Context,
    stream: &str,
) -> async_nats::jetstream::consumer::PullConsumer {
    use async_nats::jetstream::consumer::{pull, AckPolicy};
    // A broad fixture lets the tests exercise the reader's check without
    // relying on a broker to violate its own configured filter.
    js.create_stream(async_nats::jetstream::stream::Config {
        name: stream.into(),
        subjects: vec!["ck.>".into()],
        ..Default::default()
    })
    .await
    .unwrap()
    .create_consumer(pull::Config {
        durable_name: Some(AccountNames::module_consumer_name(prefrontal_core::MODULE_ID).unwrap()),
        ack_policy: AckPolicy::Explicit,
        ..Default::default()
    })
    .await
    .unwrap()
}

async fn wait_bus_ack_floor(
    consumer: &mut async_nats::jetstream::consumer::PullConsumer,
    sequence: u64,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let info = consumer.info().await.unwrap();
            if info.ack_floor.stream_sequence == sequence && info.num_ack_pending == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the test delivery must be settled and leave no pending ACK");
}

async fn subscribe_bus_terms(client: &async_nats::Client) -> async_nats::Subscriber {
    let terms = client
        .subscribe("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.>")
        .await
        .unwrap();
    client.flush().await.unwrap();
    terms
}

async fn assert_no_bus_termination(terms: &mut async_nats::Subscriber) {
    use futures_util::StreamExt;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), terms.next())
            .await
            .is_err(),
        "expected ACK, not TERM"
    );
}

async fn bus_event_filter_case(publisher: &str, event: &str, addressed: bool, family: &str) {
    use prefrontal_base::{
        basal_core_client::BasalCoreClient, flow_relay::subc_route::SubcFlowDialer,
        flow_templates::TemplateTracker,
    };
    use prefrontal_core_module::bus::{
        broca_run_events::{consume_routed, event_key, BrocaRunEvents},
        event_cursor::{core_event_filter, NatsEventCursor},
        event_readers::{EventReader, ReadFailure, Readers},
    };

    #[derive(Default)]
    struct Handler(std::sync::Mutex<Vec<String>>);
    #[async_trait::async_trait]
    impl EventReader for Handler {
        async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure> {
            self.0.lock().unwrap().push(provider.into());
            Ok(())
        }
        async fn flow_owner_notice(&self, params: serde_json::Value) -> Result<(), ReadFailure> {
            assert_eq!(params, serde_json::json!({}));
            self.0.lock().unwrap().push("owner".into());
            Ok(())
        }
        async fn catalog_changed(&self) -> Result<(), ReadFailure> {
            self.0.lock().unwrap().push("catalog".into());
            Ok(())
        }
        async fn card_settled(&self) -> Result<(), ReadFailure> {
            self.0.lock().unwrap().push("consent".into());
            Ok(())
        }
    }

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (_child, client, _) = start_bus_with_config(root.path(), None).await;
    let js = async_nats::jetstream::new(client.clone());
    let account = AccountNames::derive("box_test").unwrap();
    let stream = &account.streams().event;
    let mut consumer = test_bus_broad_durable(&js, stream).await;
    let mut terms = subscribe_bus_terms(&client).await;
    let mut cursor =
        NatsEventCursor::bind(js.clone(), stream, core_event_filter(&account).unwrap())
            .await
            .unwrap();
    let handler = Arc::new(Handler::default());
    let readers = Readers {
        handler: handler.clone(),
        cadence: Arc::default(),
    };
    let hub = BrocaRunEvents::default();
    let tracker = TemplateTracker::with_queue_capacity(
        store(root.path()),
        Arc::new(BasalCoreClient::new(Arc::new(SubcFlowDialer::new(
            root.path().join("unused"),
        )))),
        1,
    );

    let publish = |on_subject: bool, seq: u64| {
        let account = if family == "broca" && !on_subject {
            AccountNames::derive("box_other").unwrap()
        } else {
            account.clone()
        };
        let subject = if (on_subject == addressed) && family != "broca" {
            account.event_subject_with_reader(publisher, event, 1, prefrontal_core::MODULE_ID)
        } else {
            account.event_subject(publisher, event, 1)
        }
        .unwrap();
        let mut headers = async_nats::HeaderMap::new();
        let id = if family == "broca" {
            for (key, value) in [
                ("kind", event),
                ("run_id", "run"),
                ("epoch", "epoch"),
                ("session_ref", "0123456789abcdef0123456789abcdef"),
            ] {
                headers.insert(key, value);
            }
            event_key("epoch", "run", seq, &subject, None)
        } else {
            headers.insert("flow_id", "flow-subject-test");
            headers.insert("agent", "agent_test");
            format!("flow-subject-test:{seq}")
        };
        headers.insert("seq", seq.to_string());
        headers.insert("Nats-Msg-Id", id);
        headers.insert(
            "Ck-Content-Digest",
            cortexkit_bus_trait::ContentDigest::of_bytes(b"{}").to_string(),
        );
        js.publish_with_headers(subject, headers, b"{}".as_slice().into())
    };

    publish(false, 1).await.unwrap().await.unwrap();
    assert!(
        !consume_routed(&mut cursor, &hub, Some(&tracker), Some(&readers), &account)
            .await
            .unwrap()
    );
    assert!(handler.0.lock().unwrap().is_empty());
    wait_bus_ack_floor(&mut consumer, 1).await;

    publish(true, 2).await.unwrap().await.unwrap();
    assert!(
        consume_routed(&mut cursor, &hub, Some(&tracker), Some(&readers), &account)
            .await
            .unwrap()
    );
    wait_bus_ack_floor(&mut consumer, 2).await;
    match family {
        "basal_lifecycle" => {
            // A second notice must be delayed because the first filled the queue.
            publish(true, 3).await.unwrap().await.unwrap();
            assert!(
                consume_routed(&mut cursor, &hub, Some(&tracker), Some(&readers), &account)
                    .await
                    .unwrap()
            );
            assert_eq!(consumer.info().await.unwrap().num_ack_pending, 1);
        }
        "broca" => assert_eq!(hub.health()["applied"], 1),
        _ => assert_eq!(*handler.0.lock().unwrap(), [family]),
    }
    assert_no_bus_termination(&mut terms).await;
}

#[tokio::test]
async fn bus_event_provider_acks_and_drops_unsubscribed_wake() {
    for provider in ["aft", "basal", "cerebellum"] {
        bus_event_filter_case(provider, "late_result_ready", true, provider).await;
    }
}

#[tokio::test]
async fn bus_event_catalog_acks_and_drops_unsubscribed_wake() {
    bus_event_filter_case("fusiform", "catalog_changed", false, "catalog").await;
}

#[tokio::test]
async fn bus_event_owner_acks_and_drops_unsubscribed_notice() {
    bus_event_filter_case("basal", "flow_owner_notice", false, "owner").await;
}

#[tokio::test]
async fn bus_event_consent_acks_and_drops_unsubscribed_wake() {
    bus_event_filter_case("cingulate", "card_settled", true, "consent").await;
}

#[tokio::test]
async fn bus_event_flow_templates_ack_and_drop_unsubscribed_lifecycle_notice() {
    bus_event_filter_case("basal", "flow_instance_created", false, "basal_lifecycle").await;
}

#[tokio::test]
async fn bus_event_broca_acks_and_drops_unsubscribed_notice() {
    bus_event_filter_case("broca", "run.started", false, "broca").await;
}

async fn bus_handoff_filter_case(on_family: &str, off_family: &str) {
    use prefrontal_base::bus::handoff::read_loop;
    use std::sync::atomic::{AtomicBool, Ordering};

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (_child, client, _) = start_bus_with_config(root.path(), None).await;
    let js = async_nats::jetstream::new(client.clone());
    let account = AccountNames::derive("box_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
    let streams = account.streams();
    let stream = if on_family == "peer" {
        &streams.peer
    } else {
        &streams.wake
    };
    let mut consumer = test_bus_broad_durable(&js, stream).await;
    let mut terms = subscribe_bus_terms(&client).await;
    let spec =
        cortexkit_bus_naming::federation_consumer_specs(&account, prefrontal_core::MODULE_ID)
            .unwrap()
            .into_iter()
            .find(|spec| &spec.consumer.stream == stream)
            .unwrap();
    let store = store(root.path());
    // A receiver accepts or refuses a hand-off only once its residence follower is
    // current and has a row for the agent; without both it holds the frame on the bus.
    assert!(store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: "agent_test".into(),
                status: "held_elsewhere".into(),
                holder: None,
                holder_box: Some("cccccccccccccccccccccccccccccccc".into()),
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            }
        )
        .unwrap());
    store.set_entorhinal_residence_current(true);
    let received = Arc::new(AtomicBool::new(false));
    let reader = tokio::spawn(read_loop(
        js.clone(),
        store.clone(),
        account.account().into(),
        spec.consumer,
        received.clone(),
    ));
    let publish = |family: &str, id: &str| {
        let subject = format!(
            "ck.{}.{family}.fed.bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.agent_test.handoff",
            account.account()
        );
        let frame = serde_json::json!({
            "v": 1, "delivery_id": id, "agent_id": "agent_test", "gen": 1, "family": family,
            "sender": null,
            "item": {"kind": "notice", "attention": "ride", "text": "hello", "created_at_ms": 1},
        });
        js.publish(subject, serde_json::to_vec(&frame).unwrap().into())
    };

    publish(off_family, "off").await.unwrap().await.unwrap();
    wait_bus_ack_floor(&mut consumer, 1).await;
    assert!(
        !received.load(Ordering::Acquire),
        "the other family must not reach hand-off ingestion"
    );
    assert!(store
        .bus_lookup("off:custody:agent_held_elsewhere:1")
        .unwrap()
        .is_none());

    publish(on_family, "on").await.unwrap().await.unwrap();
    wait_bus_ack_floor(&mut consumer, 2).await;
    assert!(received.load(Ordering::Acquire));
    assert!(store
        .bus_lookup("on:custody:agent_held_elsewhere:1")
        .unwrap()
        .is_some());
    assert_no_bus_termination(&mut terms).await;
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn bus_handoff_peer_durable_acks_and_drops_wake() {
    bus_handoff_filter_case("peer", "wake").await;
}

#[tokio::test]
async fn bus_handoff_wake_durable_acks_and_drops_peer() {
    bus_handoff_filter_case("wake", "peer").await;
}

#[tokio::test]
async fn broca_store_publication_reaches_the_event_durable_with_core_grants() {
    use async_nats::jetstream::consumer::{pull, AckPolicy, DeliverPolicy};
    use cortexkit_bus_naming::{delivery_authority_permissions, event_consumer_specs, Operation};
    use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
    use futures_util::StreamExt;
    use prefrontal_core_module::bus::{
        broca_run_events::{consume_routed, BrocaRunEvents},
        event_cursor::{core_event_filter, NatsEventCursor},
        event_readers::{EventReader, ReadFailure, Readers},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct LateResults(AtomicUsize);
    #[async_trait::async_trait]
    impl EventReader for LateResults {
        async fn catalog_changed(&self) -> Result<(), ReadFailure> {
            unreachable!()
        }
        async fn late_result_ready(&self, provider: &str) -> Result<(), ReadFailure> {
            assert_eq!(provider, "aft");
            if self.0.fetch_add(1, Ordering::SeqCst) < 2 {
                Err(ReadFailure::Retry("AFT unavailable".into()))
            } else {
                Ok(())
            }
        }
        async fn flow_owner_notice(&self, _: serde_json::Value) -> Result<(), ReadFailure> {
            unreachable!()
        }
        async fn card_settled(&self) -> Result<(), ReadFailure> {
            unreachable!()
        }
    }

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let account = AccountNames::derive("box_sample").unwrap();
    let stream_name = &account.streams().event;
    let module = prefrontal_core::MODULE_ID;
    let credential = "UPREFRONTALTESTBUS";
    let grants = delivery_authority_permissions(&account, credential, module, &[]).unwrap();
    let subjects = |operation| {
        serde_json::to_string(
            &grants
                .iter()
                .filter(|grant| grant.operation == operation)
                .map(|grant| &grant.subject)
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let config = root.path().join("server.conf");
    std::fs::write(
        &config,
        format!(
            "authorization {{ users: [{{ user: admin, password: test }}, \
             {{ user: core, password: test, permissions: {{ publish: {}, subscribe: {} }} }}] }}",
            subjects(Operation::Publish),
            subjects(Operation::Subscribe),
        ),
    )
    .unwrap();
    let (mut child, admin, url) = start_bus_with_config(root.path(), Some(&config)).await;
    let admin = async_nats::jetstream::new(admin);
    let stream = admin
        .create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![account.event_binding()],
            ..Default::default()
        })
        .await
        .unwrap();
    let spec = event_consumer_specs(&account)
        .unwrap()
        .into_iter()
        .find(|spec| spec.consumer.durable == prefrontal_core::module_name!("m_", ""))
        .unwrap();
    let mut consumer = stream
        .create_consumer(pull::Config {
            durable_name: Some(spec.consumer.durable),
            filter_subjects: spec.consumer.filter_subjects,
            ack_policy: AckPolicy::Explicit,
            deliver_policy: DeliverPolicy::All,
            ack_wait: Duration::from_millis(100),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    let connection = NatsConnection::connect(
        url.as_str(),
        async_nats::ConnectOptions::with_user_and_password("core".into(), "test".into()),
        ConnectConfig::new(credential).unwrap(),
    )
    .await
    .unwrap();
    let mut cursor = NatsEventCursor::bind(
        async_nats::jetstream::new(connection.client()),
        stream_name,
        core_event_filter(&account).unwrap(),
    )
    .await
    .unwrap();
    let hub = BrocaRunEvents::default();
    hub.attached();
    assert!(!hub.publisher_live());

    let aft_subject = account
        .event_subject_with_reader("aft", "late_result_ready", 1, module)
        .unwrap();
    for _ in 0..2 {
        admin
            .publish(aft_subject.clone(), Default::default())
            .await
            .unwrap()
            .await
            .unwrap();
    }

    let sample: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-run-events-store-1116/01-run.started.json"
    ))
    .unwrap();
    let mut headers = async_nats::HeaderMap::new();
    for (key, value) in sample["headers"].as_object().unwrap() {
        headers.insert(key.as_str(), value.as_str().unwrap());
    }
    headers.insert("Nats-Msg-Id", sample["nats_msg_id"].as_str().unwrap());
    let published = admin
        .publish_with_headers(
            sample["subject"].as_str().unwrap().to_owned(),
            headers,
            sample["body"].as_str().unwrap().as_bytes().to_vec().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    // Leave two deliveries per `late_result_ready` wake unacked, without waiting for the
    // production retry delay. Both slots are now occupied ahead of Broca.
    for attempt in 1..=2 {
        let mut batch = consumer
            .batch()
            .max_messages(2)
            .expires(Duration::from_secs(5))
            .messages()
            .await
            .unwrap();
        for _ in 0..2 {
            let delivery = batch.next().await.unwrap().unwrap();
            assert_eq!(delivery.subject.as_str(), aft_subject);
            assert_eq!(delivery.info().unwrap().delivered, attempt);
        }
    }
    let info = consumer.info().await.unwrap();
    assert_eq!(
        (info.num_pending, info.num_ack_pending, info.num_redelivered),
        (1, 2, 2)
    );
    let handler = Arc::new(LateResults::default());
    let readers = Readers {
        handler: handler.clone(),
        cadence: Arc::default(),
    };
    tokio::time::sleep(Duration::from_millis(120)).await;
    for _ in 0..2 {
        assert!(
            consume_routed(&mut cursor, &hub, None, Some(&readers), &account)
                .await
                .unwrap()
        );
    }
    let info = consumer.info().await.unwrap();
    assert_eq!(
        info.num_ack_pending, 0,
        "repeated AFT retries must release both slots: {info:?}"
    );
    assert_eq!(handler.0.load(Ordering::SeqCst), 2);
    assert!(
        consume_routed(&mut cursor, &hub, None, Some(&readers), &account)
            .await
            .unwrap()
    );
    assert_eq!(hub.health()["received"], 1);
    assert_eq!(hub.health()["applied"], 1);
    assert!(hub.publisher_live());
    let info = consumer.info().await.unwrap();
    assert_eq!(info.ack_floor.stream_sequence, published.sequence);
    assert_eq!((info.num_pending, info.num_ack_pending), (0, 0));

    let published = admin
        .publish(aft_subject, Default::default())
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(
        consume_routed(&mut cursor, &hub, None, Some(&readers), &account)
            .await
            .unwrap()
    );
    assert_eq!(handler.0.load(Ordering::SeqCst), 3);
    assert!(!readers.cadence.poll_due("aft", Duration::from_secs(300)));
    assert_eq!(
        consumer.info().await.unwrap().ack_floor.stream_sequence,
        published.sequence
    );
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn stored_board_commit_round_trips_board_changed_wire_sample() {
    use prefrontal_core::rooms::types::{BoardPostInput, BoardWriteLane, RoomIdentity};
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "BOARD_SAMPLE".into(),
            subjects: vec!["ck.box_test.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    let owner = RoomIdentity::new("opencode", "sample");
    store
        .seed_board_agent_for_tests(
            "ag_board_sample",
            &owner,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let before = store.board_change_snapshot().unwrap().0;
    store
        .board_owner_post(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Artifacts,
                block_type: Some("artifact".into()),
                rev: None,
                props: Some(serde_json::json!({"text":"sample"})),
                text: None,
                block_id: Some("sample-block".into()),
                send_id: "sample-send".into(),
                now: Some(10),
            },
        )
        .unwrap();
    let seq = store.board_change_snapshot().unwrap().1["ag_board_sample"];
    assert!(
        seq > before,
        "the native post advances the board change cursor"
    );
    let id = format!("board:ag_board_sample:{seq}");
    let row = store
        .bus_lookup(&id)
        .unwrap()
        .expect("board commit must enqueue the event");
    assert_eq!(
        row.payload_json.as_deref(),
        Some(format!(r#"{{"agent_id":"ag_board_sample","seq":{seq}}}"#).as_str())
    );
    let publisher = NatsPublisher(js);
    let account = AccountNames::derive("box_test").unwrap();
    let mut retries = FamilyRetries::default();
    for _ in 0..20 {
        if store
            .bus_lookup(&id)
            .unwrap()
            .unwrap()
            .published_at
            .is_some()
        {
            break;
        }
        assert!(
            drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
                .await
                .unwrap()
        );
    }
    let sent = store.bus_lookup(&id).unwrap().unwrap();
    assert_eq!(sent.published_at, Some(100));
    let message = stream
        .get_raw_message(sent.stream_seq.unwrap() as u64)
        .await
        .unwrap();
    assert_eq!(message.headers.iter().count(), 3);
    let captured = serde_json::json!({
        "subject":message.subject.as_str(),
        "headers":{
            "Nats-Msg-Id":message.headers.get("Nats-Msg-Id").unwrap().as_str(),
            "Ck-Kind":message.headers.get("Ck-Kind").unwrap().as_str(),
            "Ck-Content-Digest":message.headers.get("Ck-Content-Digest").unwrap().as_str()
        },
        "body":std::str::from_utf8(message.payload.as_ref()).unwrap()
    });
    let expected: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/bus-rows-v1/board_changed.v1.json"
    ))
    .unwrap();
    assert_eq!(captured["subject"], expected["subject"]);
    assert_eq!(
        captured["headers"]["Ck-Kind"],
        expected["headers"]["Ck-Kind"]
    );
    assert_eq!(captured["headers"]["Nats-Msg-Id"], id);
    assert_eq!(captured["body"].as_str(), row.payload_json.as_deref());
    assert_eq!(
        message.headers.get("Ck-Content-Digest").unwrap().as_str(),
        format!("{:x}", Sha256::digest(message.payload.as_ref()))
    );
    if let Ok(output) = std::env::var("BUS_ROWS_SAMPLE_OUTPUT") {
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(
            Path::new(&output).join("board_changed.v1.json"),
            format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
        )
        .unwrap();
    }
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn agent_and_flow_commits_round_trip_wire_samples() {
    use prefrontal_core_store::{
        agent_identity_replica::{IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot},
        agent_registry::{AgentResidence, AgentRole, ResidenceHarness, ResidenceState},
        flow_templates::{InstanceEvent, InstanceRecord},
    };
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "AGENT_FLOW_SAMPLE".into(),
            subjects: vec![prefrontal_core::module_name!("ck.box_test.event.", ".>").into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    let machine = store.ensure_local_machine_binding().unwrap();
    prefrontal_core_module::identity_test_support::await_first_identity_import(&store);
    let epoch = store.begin_agent_identity_sync("sample").unwrap();
    let mut agent = IdentityAgent {
        agent_id: "ag_agent_sample".into(),
        name: "Sample".into(),
        name_version: 1,
        name_normalization_version: 1,
        tag: "sample".into(),
        labels: vec![],
        role: AgentRole::Assistant,
        project_id: None,
        workspace_id: None,
        avatar: None,
        github_identity: None,
        status: "live".into(),
        merged_into: None,
        supervisor_agent_id: None,
        request_key: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        terminal_at_ms: None,
        agent_generation: 1,
    };
    let mut survivor = agent.clone();
    survivor.agent_id = "ag_survivor_sample".into();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                agents: vec![agent.clone(), survivor.clone()],
                claims: vec![],
            },
            epoch,
            2,
        )
        .unwrap();
    store.activate_agent_identity_replica(3).unwrap();
    assert!(store
        .bind_agent_first_residence(
            &agent.agent_id,
            &AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"server","session":"sample","version":1}"#.into(),
                epoch: 1,
                state: ResidenceState::Live
            },
            None,
            4
        )
        .unwrap());
    agent.status = "merged".into();
    agent.merged_into = Some(survivor.agent_id.clone());
    agent.terminal_at_ms = Some(5);
    survivor.status = "retired".into();
    survivor.terminal_at_ms = Some(6);
    for (seq, op, row) in [(2, "agent.merge", agent), (3, "agent.dispose", survivor)] {
        store
            .apply_agent_identity_page(
                &IdentityPage {
                    incarnation: "0123456789abcdef".into(),
                    generation: seq,
                    cursor: seq,
                    entries: vec![IdentityEntry {
                        seq,
                        op: op.into(),
                        agent_id: row.agent_id.clone(),
                        agent_generation: row.agent_generation,
                        row,
                        claims: vec![],
                        old_display_name: None,
                        new_display_name: None,
                        status: None,
                        merged_into: None,
                    }],
                },
                epoch,
                seq + 10,
            )
            .unwrap();
    }
    store
        .flow_template_apply_event(
            InstanceEvent::Created,
            &InstanceRecord {
                flow_id: "flow_sample".into(),
                template: "sample-template".into(),
                version: 1,
                agent_id: "ag_survivor_sample".into(),
                expires_at: 9999,
                seq: 1,
                next_fire_at_ms: None,
                fire_is_due: false,
                params: None,
            },
            20,
        )
        .unwrap();
    let publisher = NatsPublisher(js);
    let account = AccountNames::derive("box_test").unwrap();
    let mut retries = FamilyRetries::default();
    for (file, id, kind) in [
        (
            "agent_changed.created.v1.json",
            "agent:ag_agent_sample:created:2",
            "agent_changed.v1",
        ),
        (
            "agent_changed.residence_moved.v1.json",
            "agent:ag_agent_sample:residence_moved:3",
            "agent_changed.v1",
        ),
        (
            "agent_changed.merged.v1.json",
            "agent:ag_agent_sample:merged:4",
            "agent_changed.v1",
        ),
        (
            "agent_changed.merged_survivor.v1.json",
            "agent:ag_survivor_sample:merged:4",
            "agent_changed.v1",
        ),
        (
            "agent_changed.retired.v1.json",
            "agent:ag_survivor_sample:retired:5",
            "agent_changed.v1",
        ),
        (
            "flow_install_changed.v1.json",
            "flow_install:flow_sample:6",
            "flow_install_changed.v1",
        ),
    ] {
        for _ in 0..30 {
            if store
                .bus_lookup(id)
                .unwrap()
                .unwrap()
                .published_at
                .is_some()
            {
                break;
            }
            assert!(
                drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
                    .await
                    .unwrap()
            );
        }
        let sent = store.bus_lookup(id).unwrap().unwrap();
        assert_eq!(sent.published_at, Some(100));
        let message = stream
            .get_raw_message(sent.stream_seq.unwrap() as u64)
            .await
            .unwrap();
        assert_eq!(message.headers.iter().count(), 3);
        assert_eq!(
            message.subject.as_str(),
            format!("ck.box_test.event.{}.{kind}", prefrontal_core::MODULE_ID)
        );
        assert_eq!(message.headers.get("Ck-Kind").unwrap().as_str(), kind);
        assert_eq!(message.headers.get("Nats-Msg-Id").unwrap().as_str(), id);
        assert_eq!(
            message.headers.get("Ck-Content-Digest").unwrap().as_str(),
            format!("{:x}", Sha256::digest(message.payload.as_ref()))
        );
        assert_eq!(
            message.payload.as_ref(),
            sent.payload_json.as_ref().unwrap().as_bytes()
        );
        let captured = serde_json::json!({"subject":message.subject.as_str(),"headers":{
            "Nats-Msg-Id":message.headers.get("Nats-Msg-Id").unwrap().as_str(),
            "Ck-Kind":message.headers.get("Ck-Kind").unwrap().as_str(),
            "Ck-Content-Digest":message.headers.get("Ck-Content-Digest").unwrap().as_str()
        },"body":std::str::from_utf8(message.payload.as_ref()).unwrap()});
        if let Ok(output) = std::env::var("BUS_ROWS_SAMPLE_OUTPUT") {
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(
                Path::new(&output).join(file),
                format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
            )
            .unwrap();
        } else {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/bus-rows-v1")
                .join(file);
            let expected: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            assert_eq!(captured, expected);
        }
    }
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn route_and_late_result_commits_round_trip_wire_samples() {
    use cortexkit_role_tool_provider::scope::ScopeIdentity;
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    use prefrontal_core_store::held_worker_ask::HeldWorkerAsk;
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ROUTE_LATE_SAMPLE".into(),
            subjects: vec![prefrontal_core::module_name!("ck.box_test.event.", ".>").into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    store
        .routing_report_register_decision("decision_sample", None, 1)
        .unwrap();
    store
        .routing_report_end(
            "decision_sample",
            "run_sample",
            "task_sample",
            "{}",
            2,
            0,
            false,
        )
        .unwrap();
    let run = store.routing_report_freezable(2, 1).unwrap().remove(0);
    store
        .routing_report_freeze(
            &run,
            "outcome",
            r#"{"outcome":"completed","decision_id":"decision_sample"}"#,
            2,
        )
        .unwrap();
    let route_id = format!(
        "route:{:x}",
        Sha256::digest(br#"["decision_sample","run_sample","outcome"]"#)
    );
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID":"ask_sample","recipientKind":"parent_session","askerSessionID":"worker_sample",
        "taskID":"task_sample","parentSessionID":"head_sample","question":"sample","blocking":true,"askedAt":1
    })).unwrap();
    store
        .record_held_worker_ask(
            &input,
            &[],
            &[],
            1024,
            &HeldWorkerAsk {
                call_key: "lineage:sample",
                scope: ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
    store
        .persist_answer("ask_sample", "private answer not published", 3)
        .unwrap();
    let (_, reply) = store.held_worker_ask_results("sample", 0, 100, 3).unwrap();
    assert_eq!(reply.cursor.seq, 1);
    store.set_routing_reads_route_facts_from_stream(true);
    let publisher = NatsPublisher(js);
    let account = AccountNames::derive("box_test").unwrap();
    let mut retries = FamilyRetries::default();
    for (file, id, kind, subject) in [
        (
            "route_fact.v1.json",
            route_id.as_str(),
            "route_fact.v1",
            prefrontal_core::module_name!("ck.box_test.event.", ".route_fact.v1"),
        ),
        (
            "late_result_ready.v1.broca.json",
            "late_result:broca:1",
            "late_result_ready.v1",
            prefrontal_core::module_name!("ck.box_test.event.", ".late_result_ready.v1.broca"),
        ),
    ] {
        for _ in 0..30 {
            if store
                .bus_lookup(id)
                .unwrap()
                .unwrap()
                .published_at
                .is_some()
            {
                break;
            }
            assert!(
                drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
                    .await
                    .unwrap()
            );
        }
        let sent = store.bus_lookup(id).unwrap().unwrap();
        assert_eq!(sent.published_at, Some(100));
        let message = stream
            .get_raw_message(sent.stream_seq.unwrap() as u64)
            .await
            .unwrap();
        assert_eq!(message.subject.as_str(), subject);
        assert_eq!(message.headers.iter().count(), 3);
        assert_eq!(message.headers.get("Ck-Kind").unwrap().as_str(), kind);
        assert_eq!(message.headers.get("Nats-Msg-Id").unwrap().as_str(), id);
        assert_eq!(
            message.headers.get("Ck-Content-Digest").unwrap().as_str(),
            format!("{:x}", Sha256::digest(message.payload.as_ref()))
        );
        assert_eq!(
            message.payload.as_ref(),
            sent.payload_json.as_ref().unwrap().as_bytes()
        );
        let captured = serde_json::json!({"subject":message.subject.as_str(),"headers":{
            "Nats-Msg-Id":message.headers.get("Nats-Msg-Id").unwrap().as_str(),
            "Ck-Kind":message.headers.get("Ck-Kind").unwrap().as_str(),
            "Ck-Content-Digest":message.headers.get("Ck-Content-Digest").unwrap().as_str()
        },"body":std::str::from_utf8(message.payload.as_ref()).unwrap()});
        if let Ok(output) = std::env::var("BUS_ROWS_SAMPLE_OUTPUT") {
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(
                Path::new(&output).join(file),
                format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
            )
            .unwrap();
        } else {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/bus-rows-v1")
                .join(file);
            let expected: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            assert_eq!(captured, expected);
        }
    }
    assert!(store.routing_report_due(i64::MAX, 1).unwrap().is_empty());
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn unprovisioned_family_does_not_block_later_room_wake_or_peer_and_keeps_order() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let legacy = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "FOUNDATION_LEGACY".into(),
            subjects: vec![
                "ck.box_test.room.>".into(),
                "ck.box_test.wake.>".into(),
                "ck.box_test.peer.>".into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    let account = AccountNames::derive("box_test").unwrap();
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Outbox test".into(),
            tag: "head".into(),
            role: AgentRole::Head,
            project_id: Some("project-a".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: r#"{"server":"server","session":"session","version":1}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    // The missing stream filter belongs to the oldest family. All legacy rows
    // below are committed later and must be reached in the same drain batch.
    let conn = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    // Creating the agent also queued its board and agent announcements; the
    // drain below covers only the rows this test writes.
    tx.execute(
        "DELETE FROM bus_outbox WHERE family IN ('board','agent')",
        [],
    )
    .unwrap();
    write_outbox(
        &tx,
        &row("board", "board:a:1", Some(r#"{"agent_id":"a","seq":1}"#)),
    )
    .unwrap();
    write_outbox(
        &tx,
        &row("board", "board:a:2", Some(r#"{"agent_id":"a","seq":2}"#)),
    )
    .unwrap();
    tx.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at) VALUES ('r',1,'post','system','{}',1)", []).unwrap();
    let mut room = row("room", "room:r:1", None);
    room.object_kind = "room_events".into();
    room.object_key = "r".into();
    room.object_key2 = Some("1".into());
    room.subject = Some(account.room_post("r").unwrap());
    write_outbox(&tx, &room).unwrap();
    tx.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at) VALUES ('wf_fffffffffffffff1',?1,'condition','direct','input','ready','{}','wake',1,1)", [&agent]).unwrap();
    tx.commit().unwrap();
    store
        .queue_agent_delivery(
            &agent,
            Some("peer_later"),
            &"a".repeat(64),
            b"{}",
            "normal",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    let peer_id = prefrontal_core_store::bus_peer::message_id(&agent, "peer_later");
    let publisher = NatsPublisher(js.clone());
    let mut retries = FamilyRetries::default();
    let mut drained = 0;
    for _ in 0..100 {
        if !drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
            .await
            .unwrap()
        {
            break;
        }
        drained += 1;
    }
    assert_eq!(
        drained, 4,
        "one failed board attempt must not stop three later legacy publishes"
    );
    for (index, id) in ["room:r:1", "wake:wf_fffffffffffffff1", peer_id.as_str()]
        .into_iter()
        .enumerate()
    {
        let row = store.bus_lookup(id).unwrap().unwrap();
        assert_eq!(
            row.published_at,
            Some(100),
            "{id} was blocked by a new family"
        );
        assert_eq!(row.stream_seq, Some(index as i64 + 1));
        let message = legacy.get_raw_message(index as u64 + 1).await.unwrap();
        assert!(
            message.payload.is_empty(),
            "legacy families retain empty claim-check bodies"
        );
        assert_eq!(message.headers.get("Nats-Msg-Id").unwrap().as_str(), id);
    }
    let first = store.bus_lookup("board:a:1").unwrap().unwrap();
    assert_eq!(first.published_at, None);
    assert_eq!(first.attempts, 1);
    assert!(first.last_error.is_some());
    assert_eq!(store.bus_lookup("board:a:2").unwrap().unwrap().attempts, 0);
    assert!(
        !drain_one_with_retries(store.clone(), &account, &publisher, 1_099, &mut retries)
            .await
            .unwrap()
    );
    let events = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "FOUNDATION_BOARDS".into(),
            subjects: vec![prefrontal_core::module_name!(
                "ck.box_test.event.",
                ".board_changed.v1"
            )
            .into()],
            ..Default::default()
        })
        .await
        .unwrap();
    // Advance past even a timed-out publish's retry deadline without sleeping.
    for (index, id) in ["board:a:1", "board:a:2"].into_iter().enumerate() {
        assert!(
            drain_one_with_retries(store.clone(), &account, &publisher, 10_000, &mut retries)
                .await
                .unwrap()
        );
        let sent = store.bus_lookup(id).unwrap().unwrap();
        assert_eq!(sent.published_at, Some(10_000));
        assert_eq!(sent.stream_seq, Some(index as i64 + 1));
        let message = events.get_raw_message(index as u64 + 1).await.unwrap();
        assert_eq!(message.headers.get("Nats-Msg-Id").unwrap().as_str(), id);
    }
    assert!(
        !drain_one_with_retries(store, &account, &publisher, 10_000, &mut retries)
            .await
            .unwrap()
    );
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn session_liveness_kv_round_trip_wire_samples_and_placement_refresh() {
    use cortexkit_bus_trait::{Register, RegisterUpdate, RegisterWatch, WatchEvent};
    use prefrontal_core_module::projects_consumer::{
        refresh_agent_placement, EnumeratedProject, ProjectsConsumer, ProjectsEnumerateResult,
        ProjectsResolveResult, SessionLivenessEmitter, SessionLivenessState,
        SharedProjectsConsumer, UnavailableCause,
    };
    use std::{future::Future, pin::Pin, sync::Mutex};

    struct Projects {
        census: Mutex<ProjectsEnumerateResult>,
    }
    impl ProjectsConsumer for Projects {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }
        fn enumerate(
            &self,
        ) -> Pin<
            Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + '_>,
        > {
            let census = self.census.lock().unwrap().clone();
            Box::pin(async move { Ok(census) })
        }
        fn is_connected(&self) -> bool {
            true
        }
    }

    /// Waits for a marker put newer than `after`, skipping the delete that
    /// starts each full pass.
    async fn wait_marker(
        kv: &async_nats::jetstream::kv::Store,
        after: u64,
    ) -> async_nats::jetstream::kv::Entry {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(entry) = kv.entry("_reconciled").await.unwrap() {
                    if entry.operation == async_nats::jetstream::kv::Operation::Put
                        && entry.revision > after
                    {
                        return entry;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn wait_entry(
        kv: &async_nats::jetstream::kv::Store,
        key: &str,
        state: &str,
        project: Option<&str>,
    ) -> async_nats::jetstream::kv::Entry {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(entry) = kv.entry(key).await.unwrap() {
                    if state == "gone" {
                        if entry.operation == async_nats::jetstream::kv::Operation::Delete {
                            return entry;
                        }
                    } else if let Ok(value) =
                        serde_json::from_slice::<serde_json::Value>(&entry.value)
                    {
                        if value["state"] == state && value["projectId"].as_str() == project {
                            return entry;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    fn sample(file: &str, bucket: &str, entry: &async_nats::jetstream::kv::Entry) {
        let operation = if entry.operation == async_nats::jetstream::kv::Operation::Delete {
            "DEL"
        } else {
            "PUT"
        };
        sample_value(
            file,
            bucket,
            &entry.key,
            operation,
            std::str::from_utf8(&entry.value).unwrap(),
        );
    }

    /// The marker's value names this test process, so the sample keeps a fixed
    /// placeholder in its place and the test checks the real id separately.
    fn sample_marker(file: &str, bucket: &str, entry: &async_nats::jetstream::kv::Entry) {
        let mut value: serde_json::Value = serde_json::from_slice(&entry.value).unwrap();
        assert_eq!(
            value["bootId"],
            prefrontal_core_module::entorhinal_session_sync::process_incarnation()
        );
        value["bootId"] = "<process incarnation>".into();
        sample_value(
            file,
            bucket,
            &entry.key,
            "PUT",
            &serde_jcs::to_string(&value).unwrap(),
        );
    }

    fn sample_value(file: &str, bucket: &str, key: &str, operation: &str, value: &str) {
        let captured = serde_json::json!({
            "bucket": bucket, "key": key, "operation": operation, "value": value,
        });
        if let Ok(output) = std::env::var("BUS_ROWS_SAMPLE_OUTPUT") {
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(
                Path::new(&output).join(file),
                format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
            )
            .unwrap();
        } else {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/bus-rows-v1")
                .join(file);
            let expected: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            assert_eq!(captured, expected);
        }
    }

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, client, url) = start_bus_with_config(root.path(), None).await;
    let js = async_nats::jetstream::new(client);
    let account = AccountNames::derive("box_test").unwrap();
    let bucket = account
        .module_bucket_name(prefrontal_core::MODULE_ID, "session-liveness")
        .unwrap();
    let spec = cortexkit_bus_naming::MODULE_BUCKETS
        .iter()
        .find(|b| b.owner == prefrontal_core::MODULE_ID && b.name == "session-liveness")
        .unwrap();
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.clone(),
            history: spec.history.into(),
            max_value_size: spec.max_value_bytes as i32,
            max_bytes: spec.max_bytes as i64,
            max_age: Duration::from_secs(spec.ttl.unwrap_or(0)),
            ..Default::default()
        })
        .await
        .unwrap();
    // Reconciliation deletes stale session keys but leaves other shapes alone.
    const STALE: &str = "broca.7374616c65";
    const OUTAGE: &str = "broca.6f7574616765";
    const FOREIGN: &str = "broca.stale";
    kv.put(STALE, "old".into()).await.unwrap();
    kv.put(FOREIGN, "unrelated".into()).await.unwrap();
    // The bucket key carries the session id as lowercase hex of its bytes.
    const SESSION_KEY: &str = "broca.73657373696f6e5f73616d706c65";
    let store = store(root.path());
    let projects = Arc::new(Projects {
        census: Mutex::new(ProjectsEnumerateResult {
            generation: 1,
            workspaces: vec![],
            projects: vec![EnumeratedProject {
                rootless: false,
                project_id: "project_sample".into(),
                name: "Private project name".into(),
                workspace_id: None,
                roots: vec!["/private/repo".into()],
                root_records: None,
                implicit: false,
                ref_kind: "registered".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            }],
        }),
    });
    let shared = SharedProjectsConsumer::new(projects.clone());
    refresh_agent_placement(&store, &shared).await.unwrap();
    let emitter = Arc::new(SessionLivenessEmitter::new().with_residence_store(store.clone()));
    emitter
        .observe_transition(
            "session_sample",
            "broca",
            None,
            "/private/repo/child".into(),
            SessionLivenessState::Active,
            17,
        )
        .await;
    let connection = bus_watch_connection(&url).await;
    emitter
        .connect_session_liveness_kv(connection.clone(), bucket.clone(), &shared)
        .await;
    wait_entry(&kv, STALE, "gone", None).await;
    let active = wait_entry(&kv, SESSION_KEY, "active", Some("project_sample")).await;
    assert_eq!(active.value.as_ref(), br#"{"harness":"broca","lastActivityMs":17,"projectId":"project_sample","sessionId":"session_sample","state":"active"}"#);
    sample("session_liveness.active.json", &bucket, &active);
    // The marker goes up only after the pass has written every session.
    let marker = wait_marker(&kv, active.revision).await;
    assert_eq!(
        kv.get(FOREIGN).await.unwrap().unwrap().as_ref(),
        b"unrelated"
    );
    sample_marker("session_liveness.reconciled.json", &bucket, &marker);

    // A placement refresh, not another session report, changes the published hint.
    projects.census.lock().unwrap().projects[0].roots = vec!["/moved/repo".into()];
    refresh_agent_placement(&store, &shared).await.unwrap();
    wait_entry(&kv, SESSION_KEY, "active", None).await;

    // Each transition is published to KV without a debounce window.
    emitter
        .observe_transition(
            "session_sample",
            "broca",
            None,
            "/private/repo/child".into(),
            SessionLivenessState::Idle,
            18,
        )
        .await;
    let idle = wait_entry(&kv, SESSION_KEY, "idle", None).await;
    assert_eq!(idle.value.as_ref(), br#"{"harness":"broca","lastActivityMs":18,"projectId":null,"sessionId":"session_sample","state":"idle"}"#);
    sample("session_liveness.idle.json", &bucket, &idle);
    emitter.observe_gone("session_sample").await;
    let deleted = wait_entry(&kv, SESSION_KEY, "gone", None).await;
    sample("session_liveness.gone.json", &bucket, &deleted);

    // Reconnecting the same writer removes keys left behind during an outage.
    kv.put(OUTAGE, "old".into()).await.unwrap();
    let register = connection.register(&bucket).await.unwrap();
    let mut marker_updates = register.watch("_reconciled").await.unwrap();
    let WatchEvent::Snapshot { revision, .. } = marker_updates.next().await.unwrap() else {
        panic!("expected marker snapshot");
    };
    emitter
        .connect_session_liveness_kv(connection, bucket.clone(), &shared)
        .await;
    // Each full pass takes the marker down before it touches any session key.
    let taken_down = tokio::time::timeout(Duration::from_secs(10), async {
        let WatchEvent::Update(RegisterUpdate::Delete(entry)) =
            marker_updates.next().await.unwrap()
        else {
            panic!("expected marker deletion before the next put");
        };
        assert!(entry.revision > revision);
        entry
    })
    .await
    .unwrap();
    sample_value(
        "session_liveness.reconciled.deleted.json",
        &bucket,
        &taken_down.key,
        "DEL",
        "",
    );
    wait_entry(&kv, OUTAGE, "gone", None).await;
    assert!(kv.get(SESSION_KEY).await.unwrap().is_none());
    let again = wait_marker(&kv, marker.revision).await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&again.value).unwrap()["sessions"],
        0
    );
    drop(emitter);
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}

#[tokio::test]
async fn attribution_facts_round_trip_wire_samples_and_read_recovers_a_dropped_event() {
    use prefrontal_core_store::attribution::{Fact, Subject};
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let (mut child, js) = start_bus(root.path()).await;
    let stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ATTRIBUTION_SAMPLE".into(),
            subjects: vec!["ck.box_test.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let store = store(root.path());
    let conn = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let session = "ses_Example00000000000000000000003e8";
    conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms) VALUES('ag_attribution_sample','thalamus-harness','claude-code',?1,'/private/root','{}','{}','plan',1,1)",[session]).unwrap();
    store
        .mark_runner_head_adopted("ag_attribution_sample", "plan", 10)
        .unwrap();
    store
        .start_observe_run(
            "oneshot",
            "sample-one",
            "alfonso:sample-one",
            "/private/root",
            "model",
            20,
        )
        .unwrap();
    store
        .record_attribution_run_for_session("alfonso:sample-one", "run_sample", 30)
        .unwrap();
    conn.execute("INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,state,detail_json) VALUES('oneshot','legacy-sample','alfonso:legacy-sample','/private/root','model',1790812800000,'running','{}')",[]).unwrap();
    conn.execute("INSERT INTO routing_report_run(decision_id,run_id,task_id) VALUES('legacy-decision','run_legacy_sample','legacy-sample')",[]).unwrap();
    for _ in 0..10 {
        if store
            .attribution_backfill_batch(1790812800100)
            .unwrap()
            .completed
        {
            break;
        }
    }
    let publisher = NatsPublisher(js.clone());
    let account = AccountNames::derive("box_test").unwrap();
    let mut retries = FamilyRetries::default();
    let facts = store.attribution_read(0, 500).unwrap().facts;
    assert_eq!(facts.len(), 5);
    let mut delivered = Vec::new();
    for fact in &facts {
        assert_eq!(
            fact.fact_id,
            format!("attr:{}:{}", store.change_feed().incarnation(), fact.seq)
        );
        assert!(fact.fact_id.len() <= 128);
        assert!(
            drain_one_with_retries(store.clone(), &account, &publisher, 100, &mut retries)
                .await
                .unwrap()
        );
        let row = store.bus_lookup(&fact.fact_id).unwrap().unwrap();
        assert_eq!(row.published_at, Some(100));
        let message = stream
            .get_raw_message(row.stream_seq.unwrap() as u64)
            .await
            .unwrap();
        assert_eq!(
            message.subject.as_str(),
            prefrontal_core::module_name!("ck.box_test.event.", ".attribution_fact.v1")
        );
        assert_eq!(message.headers.iter().count(), 3);
        assert_eq!(
            message.headers.get("Nats-Msg-Id").unwrap().as_str(),
            fact.fact_id
        );
        assert_eq!(
            message.headers.get("Ck-Kind").unwrap().as_str(),
            "attribution_fact.v1"
        );
        assert_eq!(
            message.headers.get("Ck-Content-Digest").unwrap().as_str(),
            format!("{:x}", Sha256::digest(message.payload.as_ref()))
        );
        assert_eq!(
            serde_json::from_slice::<Fact>(&message.payload).unwrap(),
            *fact
        );
        assert_eq!(serde_jcs::to_vec(fact).unwrap(), message.payload.as_ref());
        // Simulate a consumer losing one attribution event, not a publisher loss.
        if fact.seq != 2 {
            delivered.push(serde_json::from_slice::<Fact>(&message.payload).unwrap());
        } else {
            js.publish(
                prefrontal_core::module_name!("ck.box_test.event.", ".board_changed.v1"),
                r#"{"agent_id":"gap","seq":1}"#.into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
        }
        // Check the real wire bytes above, then normalize the random open id
        // and its digest so captures remain comparable across store opens.
        let sample_prefix = "attr:0123456789abcdef0123456789abcdef:";
        let open_prefix = format!("attr:{}:", store.change_feed().incarnation());
        let sample_body = std::str::from_utf8(message.payload.as_ref())
            .unwrap()
            .replace(&open_prefix, sample_prefix);
        let captured = serde_json::json!({
            "subject":message.subject.as_str(),
            "headers":{
                "Nats-Msg-Id":fact.fact_id.replace(&open_prefix, sample_prefix),
                "Ck-Kind":message.headers.get("Ck-Kind").unwrap().as_str(),
                "Ck-Content-Digest":format!("{:x}", Sha256::digest(sample_body.as_bytes()))
            },
            "body":sample_body
        });
        let filename = format!("attribution_fact.{}.v1.json", fact.seq);
        if let Ok(output) = std::env::var("BUS_ROWS_SAMPLE_OUTPUT") {
            std::fs::create_dir_all(&output).unwrap();
            std::fs::write(
                Path::new(&output).join(filename),
                format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
            )
            .unwrap();
        } else {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/bus-rows-v1")
                .join(filename);
            let expected: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(captured, expected);
        }
    }
    assert_eq!(
        facts[0].subject,
        Subject::Session {
            runner: "thalamus-harness".into(),
            harness: "claude-code".into(),
            session: session.into()
        }
    );
    assert_eq!(
        facts[2].parent,
        Some(Subject::Session {
            runner: "broca".into(),
            harness: "broca".into(),
            session: "alfonso:sample-one".into()
        })
    );
    // Unrelated EVENT traffic does not advance attribution's contiguous cursor.
    let last_contiguous = delivered[0].seq;
    let received_after_drop = &delivered[1];
    assert!(received_after_drop.seq > last_contiguous + 1);
    let recovered = store.attribution_read(last_contiguous, 1).unwrap();
    assert_eq!(recovered.facts, vec![facts[1].clone()]);
    let resumed = store
        .attribution_read(recovered.next.parse().unwrap(), 1)
        .unwrap();
    assert_eq!(resumed.facts, vec![received_after_drop.clone()]);
    child.kill().await.unwrap();
    child.wait().await.unwrap();
}
