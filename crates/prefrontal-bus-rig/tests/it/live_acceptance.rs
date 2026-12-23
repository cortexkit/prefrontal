#[path = "../common/mod.rs"]
mod common;

use std::path::PathBuf;
use std::time::Duration;

use async_nats::{ConnectOptions, Event, ServerError};
use bytes::Bytes;
use common::{connect_user, TestServer};
use cortexkit_bus_naming::{
    generate_permission_golden, validate_permission_file, AccountNames, PINNED_GOLDEN_FIXTURE,
};
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use cortexkit_bus_trait::{
    attribute_sentinel_failure, BusError, CensusWatchGuard, ContentDigest, Headers,
    PermissionViolationSource, Register, RegisterWatch, Stream, StreamCursor, WatchEvent,
};
use futures_util::StreamExt;
use prefrontal_bus_rig::{check_permission_golden, FProvPlan};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

async fn connect_plane(url: &str, credential_public: &str) -> NatsConnection {
    NatsConnection::connect(
        url,
        ConnectOptions::with_user_and_password(
            credential_public.to_owned(),
            credential_public.to_owned(),
        )
        .request_timeout(Some(Duration::from_millis(500))),
        ConnectConfig::new(credential_public).expect("valid fixture credential public"),
    )
    .await
    .expect("connect plane fixture")
}

async fn next_delivery(cursor: &mut cortexkit_bus_nats::NatsStreamCursor) -> String {
    loop {
        if let Some(delivery) = cursor.next().await.expect("pull delivery") {
            return delivery.message.id;
        }
    }
}

fn digest(value: &str) -> ContentDigest {
    ContentDigest::of_bytes(value.as_bytes())
}

#[tokio::test]
async fn f_prov_precedes_a4_fanout_cursor_and_withheld_census_control() {
    let plan = FProvPlan::golden_fixture().unwrap();
    let Some(server) = TestServer::start(&plan, true).await else {
        eprintln!("nats-server-absent: A4 recorded skip");
        return;
    };
    let bus_client = connect_user(&server.url, "ckbus").await;
    let mut provisioned = plan.stand_up(&bus_client).await.expect("F-PROV stands up");
    assert!(provisioned.evidence().validates());
    provisioned
        .permit_first_publish("module_gold_a")
        .expect("census key precedes first publish");

    let participant_a = connect_plane(&server.url, "participant_gold_a").await;
    let participant_b = connect_plane(&server.url, "participant_gold_b").await;
    let room_subject = plan.account.room_post("room_gold_bound").unwrap();
    // Rooms are live fanout subscriptions; only agent streams use pull durables.
    let mut room_a = participant_a
        .client()
        .subscribe(room_subject.clone())
        .await
        .unwrap();
    let mut room_b = participant_b
        .client()
        .subscribe(room_subject.clone())
        .await
        .unwrap();
    // async-nats flush() only writes to the socket; it does not wait for the
    // server to process SUB. Under load, A's publish can overtake B's SUB on
    // their separate connections, permanently losing B's live room delivery.
    // A stream information reply on each subscriber's connection is the readiness
    // signal: NATS processes that request after the preceding SUB. Use the
    // already-provisioned peer stream, which both participants may inspect.
    for participant in [&participant_a, &participant_b] {
        async_nats::jetstream::new(participant.client())
            .get_stream(&plan.account.streams().peer)
            .await
            .expect("server processed room subscription before publish");
    }
    assert!(!participant_a
        .stream(plan.account.streams().room.clone())
        .publish(&room_subject, "room-1", digest("room-1"), Headers::new())
        .await
        .expect("bound room publish")
        .duplicate());
    for room in [&mut room_a, &mut room_b] {
        assert_eq!(
            // Readiness above is event-driven; this bound only guards a hung
            // fanout, not a guessed delay for installing the subscriptions.
            timeout(Duration::from_secs(2), room.next())
                .await
                .expect("ready room subscriber receives the live publish")
                .expect("room subscription remains open")
                .subject
                .as_str(),
            room_subject
        );
    }

    let peer_subject = plan
        .account
        .peer_delivery("agent_gold_a", "session_1")
        .unwrap();
    assert!(!participant_a
        .stream(plan.account.streams().peer.clone())
        .publish(&peer_subject, "peer-1", digest("peer-1"), Headers::new())
        .await
        .expect("publish first peer delivery")
        .duplicate());
    let mut peer = participant_a
        .stream(plan.account.streams().peer.clone())
        .consumer(cortexkit_bus_trait::DurableOwner::Agent("agent_gold_a"))
        .await
        .expect("bind peer consumer");
    assert_eq!(next_delivery(&mut peer).await, "peer-1");
    peer.ack().await.unwrap();
    drop(peer);
    drop(participant_a);

    let participant_a = connect_plane(&server.url, "participant_gold_a").await;
    assert!(!participant_a
        .stream(plan.account.streams().peer.clone())
        .publish(&peer_subject, "peer-2", digest("peer-2"), Headers::new())
        .await
        .expect("publish after process restart")
        .duplicate());
    let mut peer = participant_a
        .stream(plan.account.streams().peer.clone())
        .consumer(cortexkit_bus_trait::DurableOwner::Agent("agent_gold_a"))
        .await
        .expect("same identity consumer survives restart and device re-key");
    assert_eq!(next_delivery(&mut peer).await, "peer-2");
    peer.ack().await.unwrap();

    let census = participant_a
        .register(plan.account.buckets().census.clone())
        .await
        .expect("participant binds census");
    let mut watch = census.watch("").await.expect("participant census watch");
    let snapshot = watch.next().await.expect("census snapshot");
    let mut guard = CensusWatchGuard::new();
    guard.observe(&snapshot);
    assert!(guard.check_publish("module_gold_a", &room_subject).is_ok());

    let bus = connect_plane(&server.url, "ckbus").await;
    bus.register(plan.account.buckets().census.clone())
        .await
        .unwrap()
        .delete("module_gold_a")
        .await
        .expect("withhold participant census key");
    let deletion = timeout(Duration::from_secs(2), watch.next())
        .await
        .expect("census delete event deadline")
        .expect("census delete event");
    guard.observe(&deletion);
    assert!(matches!(
        guard.check_publish("module_gold_a", &room_subject),
        Err(BusError::Denied { subject, .. }) if subject == room_subject
    ));
    provisioned.withhold_census_key_for_control("module_gold_a");
    assert!(provisioned.permit_first_publish("module_gold_a").is_err());
}

#[tokio::test]
async fn a8_distinguishes_healthy_denied_from_stopped_unavailable() {
    let plan = FProvPlan::golden_fixture().unwrap();
    let Some(mut server) = TestServer::start(&plan, false).await else {
        eprintln!("nats-server-absent: A8 recorded skip");
        return;
    };
    let bus_client = connect_user(&server.url, "ckbus").await;
    plan.stand_up(&bus_client).await.expect("F-PROV stands up");
    let bus = connect_plane(&server.url, "ckbus").await;
    let mut violations = bus.permission_violations();
    let ping = plan.account.sentinel_ping();
    let mut responder = bus.subscribe(&ping).await.expect("subscribe sentinel");
    let responder_client = bus.client();
    tokio::spawn(async move {
        if let Some(message) = responder.next().await {
            if let Some(reply) = message.reply {
                let _ = responder_client
                    .publish(reply, Bytes::from_static(b"pong"))
                    .await;
                let _ = responder_client.flush().await;
            }
        }
    });
    let requester = timeout(
        Duration::from_millis(500),
        bus.client()
            .request(ping.clone(), Bytes::from_static(b"ping")),
    )
    .await;
    assert!(requester.is_err() || requester.unwrap().is_err());
    let violation = timeout(Duration::from_secs(1), violations.next_violation())
        .await
        .expect("permission violation deadline")
        .expect("permission violation source")
        .expect("inbox publish violation");
    let denied =
        attribute_sentinel_failure(BusError::unavailable("request timed out"), Some(&violation));
    assert!(matches!(denied, BusError::Denied { .. }));

    server.stop();
    sleep(Duration::from_millis(100)).await;
    let stopped = attribute_sentinel_failure(
        BusError::unavailable("server stopped before sentinel reply"),
        None,
    );
    assert!(matches!(stopped, BusError::Unavailable { .. }));
}

#[tokio::test]
async fn a9_golden_and_live_grants_agree_with_server_denials() {
    let golden =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/grants/permission_golden.txt");
    check_permission_golden(&golden).expect("A9 regenerates and diffs the golden");

    let account = AccountNames::derive(PINNED_GOLDEN_FIXTURE.account).unwrap();
    let generated = generate_permission_golden(PINNED_GOLDEN_FIXTURE)
        .unwrap()
        .render();
    let partial =
        format!("{generated}allow bus publish $JS.API.STREAM.INFO.CK_BOX_GOLDENFIXTURE_*\n");
    assert!(validate_permission_file(&partial, &account).is_err());
    let deny = format!("{generated}deny participant publish ck.box_goldenfixture.sentinel.ping\n");
    assert!(validate_permission_file(&deny, &account).is_err());
    let mut invalid = PINNED_GOLDEN_FIXTURE;
    invalid.account = "box_a-b";
    assert!(generate_permission_golden(invalid).is_err());

    let plan = FProvPlan::golden_fixture().unwrap();
    let Some(server) = TestServer::start(&plan, true).await else {
        eprintln!("nats-server-absent: A9 live half recorded skip; golden remains authoritative");
        return;
    };
    let bus_client = connect_user(&server.url, "ckbus").await;
    let provisioned = plan.stand_up(&bus_client).await.expect("F-PROV stands up");
    assert!(provisioned.evidence().validates());

    let participant = connect_plane(&server.url, "participant_gold_a").await;
    let bound = plan.account.room_post("room_gold_bound").unwrap();
    for (stream, subject, message_id) in [
        (
            plan.account.streams().wake.as_str(),
            plan.account.wake_fire("agent_gold_a").unwrap(),
            "ack-wake",
        ),
        (
            plan.account.streams().peer.as_str(),
            plan.account
                .peer_delivery("agent_gold_a", "session_a9")
                .unwrap(),
            "ack-peer",
        ),
        (
            plan.account.streams().effect.as_str(),
            plan.account
                .effect_intent("agent_gold_a", "session_a9")
                .unwrap(),
            "ack-effect",
        ),
    ] {
        publish_pull_and_ack(
            &participant,
            stream,
            &subject,
            cortexkit_bus_trait::DurableOwner::Agent("agent_gold_a"),
            message_id,
        )
        .await;
    }
    assert!(!participant
        .stream(plan.account.streams().effect_dead.clone())
        .publish(
            &plan.account.effect_dead(),
            "dead-letter",
            digest("dead-letter"),
            Headers::new(),
        )
        .await
        .expect("participant terminal-disposition publish is granted")
        .duplicate());

    for stream in [
        &plan.account.streams().room,
        &plan.account.streams().wake,
        &plan.account.streams().peer,
        &plan.account.streams().effect,
    ] {
        expect_async_denied(
            &participant,
            &format!("$JS.API.CONSUMER.CREATE.{stream}.c_agent_gold_a"),
        )
        .await;
    }
    expect_async_denied(&participant, "$SYS.REQ.CLAIMS.UPDATE").await;
    expect_async_denied(&participant, &plan.account.sentinel_ping()).await;

    let unbound = plan.account.room_post("room_gold_unbound").unwrap();
    // Core's producer grant permits room.*.post for every room in the account.
    // Ordinary participants consume delivery traffic; their credentials grant no room publication.
    assert!(!participant
        .stream(plan.account.streams().room.clone())
        .publish(
            &unbound,
            "authority-unbound",
            digest("authority-unbound"),
            Headers::new(),
        )
        .await
        .expect("delivery authority can publish any room notification")
        .duplicate());
    let ordinary_participant = connect_plane(&server.url, "participant_gold_b").await;
    let denied_publish = ordinary_participant
        .stream(plan.account.streams().room.clone())
        .publish(&unbound, "denied", digest("denied"), Headers::new())
        .await;
    assert!(
        matches!(denied_publish, Err(BusError::Denied { .. })),
        "unbound-room publish: {denied_publish:?}"
    );
    let census = participant
        .register(plan.account.buckets().census.clone())
        .await
        .expect("census get and watch grants bind");
    census.get("module_gold_a").await.expect("census get");
    let mut watch = census.watch("module_gold").await.expect("census watch");
    assert!(matches!(
        watch.next().await.unwrap(),
        WatchEvent::Snapshot { .. }
    ));
    assert!(matches!(
        census.put("forbidden", b"write".to_vec()).await,
        Err(BusError::Denied { .. })
    ));

    default_inbox_connects_then_subscribe_is_denied(&server.url, "participant_gold_a").await;

    let bus = connect_plane(&server.url, "ckbus").await;
    let mut bus_violations = bus.permission_violations();
    bus.client()
        .publish(bound.clone(), Bytes::new())
        .await
        .expect("async publish queues before server denial");
    bus.client().flush().await.unwrap();
    assert!(
        timeout(Duration::from_secs(1), bus_violations.next_violation())
            .await
            .expect("bus workload denial deadline")
            .unwrap()
            .is_some()
    );

    let (system_events_tx, mut system_events_rx) = mpsc::unbounded_channel();
    let system = ConnectOptions::with_user_and_password(
        "system_fixture".to_owned(),
        "system_fixture".to_owned(),
    )
    .event_callback(move |event| {
        let system_events_tx = system_events_tx.clone();
        async move {
            let _ = system_events_tx.send(event);
        }
    })
    .connect(&server.url)
    .await
    .expect("connect system fixture");
    while system_events_rx.try_recv().is_ok() {}
    for subject in ["$SYS.REQ.CLAIMS.UPDATE", "$SYS.REQ.SERVER.fixture.KICK"] {
        system
            .publish(subject, Bytes::new())
            .await
            .expect("system management publish queues");
        system.flush().await.unwrap();
    }
    assert!(timeout(
        Duration::from_millis(150),
        next_permission_event(&mut system_events_rx)
    )
    .await
    .is_err());
    system
        .publish(bound, Bytes::new())
        .await
        .expect("workload publish queues before server denial");
    system.flush().await.unwrap();
    timeout(
        Duration::from_secs(1),
        next_permission_event(&mut system_events_rx),
    )
    .await
    .expect("system workload denial deadline");
}

async fn publish_pull_and_ack(
    connection: &NatsConnection,
    stream: &str,
    subject: &str,
    owner: cortexkit_bus_trait::DurableOwner<'_>,
    message_id: &str,
) {
    assert!(!connection
        .stream(stream)
        .publish(subject, message_id, digest(message_id), Headers::new())
        .await
        .expect("allowed workload publish")
        .duplicate());
    let mut cursor = connection
        .stream(stream)
        .consumer(owner)
        .await
        .expect("own pull and INFO are granted");
    assert_eq!(next_delivery(&mut cursor).await, message_id);
    cursor
        .ack()
        .await
        .expect("own literal ack subject is granted");
}

async fn expect_async_denied(connection: &NatsConnection, subject: &str) {
    let mut violations = connection.permission_violations();
    connection
        .client()
        .publish(subject.to_owned(), Bytes::new())
        .await
        .expect("asynchronous publish queues before denial");
    connection.client().flush().await.unwrap();
    let violation = timeout(Duration::from_secs(1), violations.next_violation())
        .await
        .expect("permission denial deadline")
        .expect("permission violation source");
    assert!(violation.is_some(), "{subject} was not denied");
}

async fn next_permission_event(events: &mut mpsc::UnboundedReceiver<Event>) {
    loop {
        if let Some(event) = events.recv().await {
            match event {
                Event::ServerError(ServerError::AuthorizationViolation) => return,
                Event::ServerError(ServerError::Other(reason))
                    if reason.to_ascii_lowercase().contains("permission") =>
                {
                    return;
                }
                _ => {}
            }
        }
    }
}

async fn default_inbox_connects_then_subscribe_is_denied(url: &str, user: &str) {
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let client = ConnectOptions::with_user_and_password(user.to_owned(), user.to_owned())
        .event_callback(move |event| {
            let events_tx = events_tx.clone();
            async move {
                let _ = events_tx.send(event);
            }
        })
        .connect(url)
        .await
        .expect("valid user connects before inbox subscription is checked");
    let inbox = client.new_inbox();
    assert!(!inbox.as_str().starts_with("_INBOX.participant_gold_a."));
    let _subscriber = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribe is asynchronous");
    client.flush().await.unwrap();
    let event = timeout(Duration::from_secs(1), async {
        loop {
            if let Some(event) = events_rx.recv().await {
                if matches!(
                    event,
                    Event::ServerError(ServerError::AuthorizationViolation)
                        | Event::ServerError(ServerError::Other(_))
                ) {
                    return event;
                }
            }
        }
    })
    .await
    .expect("default inbox subscribe denial deadline");
    assert!(matches!(event, Event::ServerError(_)));
}
