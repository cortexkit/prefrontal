#[path = "../common/mod.rs"]
mod common;

use std::time::Duration;

use async_nats::jetstream::{
    self,
    consumer::{pull, push, AckPolicy, IntoConsumerConfig},
};
use bytes::Bytes;
use common::{connect_user, TestServer};
use cortexkit_bus_naming::{flow_engine_permissions, Operation};
use futures_util::StreamExt;
use prefrontal_bus_rig::FProvPlan;
use tokio::time::{sleep, timeout, Instant};

async fn fixture() -> (
    TestServer,
    FProvPlan,
    async_nats::Client,
    async_nats::Client,
) {
    let plan = FProvPlan::golden_fixture().unwrap();
    let server = TestServer::start(&plan, true)
        .await
        .expect("E3 requires a live nats-server; install it rather than skipping grants");
    let bus = connect_user(&server.url, "ckbus").await;
    plan.stand_up(&bus).await.unwrap();
    let flow = connect_user(&server.url, "basal").await;
    (server, plan, bus, flow)
}

async fn denied(url: &str, user: &str, subject: String) {
    use cortexkit_bus_trait::PermissionViolationSource;
    let connection = cortexkit_bus_nats::NatsConnection::connect(
        url,
        async_nats::ConnectOptions::with_user_and_password(user.to_owned(), user.to_owned()),
        cortexkit_bus_nats::ConnectConfig::new(user).unwrap(),
    )
    .await
    .unwrap();
    let mut violations = connection.permission_violations();
    connection
        .client()
        .publish(subject.clone(), Bytes::from_static(b"{}"))
        .await
        .unwrap();
    connection.client().flush().await.unwrap();
    let violation = timeout(Duration::from_secs(2), violations.next_violation())
        .await
        .expect("server denial deadline")
        .unwrap()
        .expect("server must report a permission violation");
    assert_eq!(violation.subject, subject);
}

#[tokio::test]
async fn e3_event_publish_pull_and_subject_local_eviction() {
    let (server, plan, bus, flow) = fixture().await;
    let js = jetstream::new(bus);
    let name = plan.account.streams().event.clone();
    let mut config = js
        .get_stream(&name)
        .await
        .unwrap()
        .info()
        .await
        .unwrap()
        .config
        .clone();
    config.max_messages_per_subject = 3;
    js.update_stream(config).await.unwrap();
    let stream = js.get_stream(&name).await.unwrap();
    stream
        .create_consumer(pull::Config {
            durable_name: Some("m_basal".into()),
            ack_policy: AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    stream
        .create_consumer(pull::Config {
            durable_name: Some("c_agent_gold_a".into()),
            ack_policy: AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let participant = connect_user(&server.url, "participant_gold_b").await;
    let publisher = jetstream::new(participant.clone());
    let noisy = format!("ck.{}.event.module_gold_b.noisy.v1", plan.account.account());
    let quiet = format!("ck.{}.event.module_gold_b.quiet.v1", plan.account.account());
    let foreign = format!("ck.{}.event.module_gold_a.noisy.v1", plan.account.account());
    let quiet_ack = publisher
        .publish(quiet.clone(), Bytes::from_static(b"quiet"))
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!quiet_ack.duplicate);
    let quiet_seq = quiet_ack.sequence;
    let mut sequences = Vec::new();
    for i in 0..6 {
        let ack = publisher
            .publish(noisy.clone(), Bytes::from(i.to_string()))
            .await
            .unwrap()
            .await
            .unwrap();
        assert!(!ack.duplicate);
        sequences.push(ack.sequence);
    }
    denied(&server.url, "participant_gold_b", foreign).await;
    let state = stream.get_info().await.unwrap().state;
    assert_eq!(
        state.messages, 4,
        "three noisy records plus the untouched quiet record"
    );
    assert_eq!(quiet_seq, 1);
    assert_eq!(sequences, [2, 3, 4, 5, 6, 7]);
    let flow_js = jetstream::new(flow.clone());
    let consumer = flow_js
        .get_stream(&name)
        .await
        .unwrap()
        .get_consumer::<pull::Config>("m_basal")
        .await
        .unwrap();
    let mut batch = consumer.fetch().max_messages(4).messages().await.unwrap();
    let mut read = Vec::new();
    timeout(Duration::from_secs(3), async {
        while let Some(msg) = batch.next().await {
            let msg = msg.unwrap();
            read.push(msg.payload.clone());
            msg.ack().await.unwrap();
        }
    })
    .await
    .expect("m_basal pull must finish");
    assert_eq!(read, ["quiet", "3", "4", "5"].map(Bytes::from));
    denied(
        &server.url,
        "basal",
        format!("$JS.API.CONSUMER.MSG.NEXT.{name}.c_agent_gold_a"),
    )
    .await;
    for durable in ["m_basal", "m_other"] {
        denied(
            &server.url,
            "basal",
            format!("$JS.API.CONSUMER.DELETE.{name}.{durable}"),
        )
        .await;
    }
}

#[tokio::test]
async fn e3_unnamed_ordered_consumer_reads_with_flow_control() {
    let (server, plan, bus, flow) = fixture().await;
    let observer = connect_user(&server.url, "wire_observer").await;
    let name = plan.account.streams().event.clone();
    let mut creates = observer
        .subscribe("$JS.API.CONSUMER.CREATE.>")
        .await
        .unwrap();
    let mut fc = observer
        .subscribe(format!("$JS.FC.{name}.>"))
        .await
        .unwrap();
    observer.flush().await.unwrap();
    let subject = format!("ck.{}.event.module_gold_b.bulk.v1", plan.account.account());
    let publisher = jetstream::new(connect_user(&server.url, "participant_gold_b").await);
    // Exceed the server's delivery window so reads cannot finish unless the client replies on $JS.FC.
    const COUNT: usize = 192;
    for _ in 0..COUNT {
        let ack = publisher
            .publish(subject.clone(), Bytes::from(vec![7; 256 * 1024]))
            .await
            .unwrap()
            .await
            .unwrap();
        assert!(!ack.duplicate);
    }
    let flow_js = jetstream::new(flow.clone());
    let stream = flow_js.get_stream(&name).await.unwrap();
    let create = stream.create_consumer(push::OrderedConfig {
        deliver_subject: flow.new_inbox(),
        filter_subject: subject.clone(),
        ..Default::default()
    });
    let consumer = timeout(Duration::from_secs(6), create).await.expect("ordered CREATE timed out; inspect the server permission violation for the exact subject").expect("plain unnamed CREATE grant refused async-nats; do not widen it here");
    let sent = timeout(Duration::from_secs(2), creates.next())
        .await
        .unwrap()
        .unwrap()
        .subject
        .to_string();
    eprintln!("E3 exact async-nats filtered ordered create subject: {sent}");
    assert_eq!(
        sent,
        format!("$JS.API.CONSUMER.CREATE.{name}"),
        "extended CREATE requires a commons grant change, not a local widening"
    );
    let mut messages = consumer.messages().await.unwrap();
    timeout(Duration::from_secs(15), async {
        for _ in 0..COUNT {
            let msg = messages
                .next()
                .await
                .expect("ordered stream ended")
                .expect("ordered read");
            assert_eq!(msg.subject.as_str(), subject);
            assert_eq!(msg.payload.len(), 256 * 1024);
        }
    })
    .await
    .expect("ordered consumer stalled: check $JS.FC publish grant");
    timeout(Duration::from_secs(2), fc.next())
        .await
        .expect("backlog must actually exercise flow-control replies")
        .expect("observed flow-control response");
    for config in [
        push::Config {
            name: Some("forbidden_named".into()),
            deliver_subject: flow.new_inbox(),
            filter_subject: subject.clone(),
            ..Default::default()
        },
        push::Config {
            durable_name: Some("forbidden_durable".into()),
            deliver_subject: flow.new_inbox(),
            filter_subject: subject,
            ..Default::default()
        },
    ] {
        let refused_subject = format!(
            "$JS.API.CONSUMER.CREATE.{name}.{}.{}",
            config
                .name
                .as_ref()
                .or(config.durable_name.as_ref())
                .unwrap(),
            config.filter_subject
        );
        denied(&server.url, "basal", refused_subject).await;
        let result = timeout(Duration::from_secs(2), stream.create_consumer(config)).await;
        assert!(
            result.is_err() || result.unwrap().is_err(),
            "named/durable CREATE was admitted"
        );
    }
    drop(bus);
}

#[tokio::test]
async fn subc_ordered_reset_finishes_without_delete_permission() {
    let (server, plan, bus, flow) = fixture().await;
    let grants = flow_engine_permissions(&plan.account, "basal", "basal").unwrap();
    assert!(!grants.iter().any(|row| row.operation == Operation::Publish
        && row.subject.starts_with(&format!(
            "$JS.API.CONSUMER.DELETE.{}.",
            plan.account.streams().event
        ))));
    let subject = format!("ck.{}.event.module_gold_b.reset.v1", plan.account.account());
    let publisher = jetstream::new(connect_user(&server.url, "participant_gold_b").await);
    let name = plan.account.streams().event.clone();
    let stream = jetstream::new(flow.clone())
        .get_stream(&name)
        .await
        .unwrap();
    let consumer = stream
        .create_consumer(push::OrderedConfig {
            deliver_subject: flow.new_inbox(),
            filter_subject: subject.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let old_name = consumer.cached_info().name.clone();
    let mut messages = consumer.messages().await.unwrap();
    let before = publisher
        .publish(subject.clone(), Bytes::from_static(b"before"))
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!before.duplicate);
    assert_eq!(
        timeout(Duration::from_secs(3), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .payload,
        Bytes::from_static(b"before")
    );
    jetstream::new(bus)
        .get_stream(&name)
        .await
        .unwrap()
        .delete_consumer(&old_name)
        .await
        .unwrap();
    let after = publisher
        .publish(subject, Bytes::from_static(b"after"))
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!after.duplicate);
    let recovered = timeout(Duration::from_secs(15), async {
        loop {
            match messages
                .next()
                .await
                .expect("ordered stream must remain open")
            {
                Ok(message) => return message,
                // Missing heartbeats signal the deleted consumer; the next poll recreates it.
                Err(error) if error.kind() == push::OrderedErrorKind::MissingHeartbeat => continue,
                Err(error) => panic!("ordered reset failed: {error:?}"),
            }
        }
    })
    .await
    .expect("ordered consumer must recover after bus-user deletion without its own DELETE grant");
    assert_eq!(recovered.payload, Bytes::from_static(b"after"));
}

#[tokio::test]
async fn subc_abandoned_ordered_consumer_expires() {
    let (_server, plan, bus, flow) = fixture().await;
    let name = plan.account.streams().event.clone();
    let stream = jetstream::new(flow.clone())
        .get_stream(&name)
        .await
        .unwrap();
    // Keep OrderedConfig's no-ack, heartbeat and flow-control settings, but shorten its 30s inactivity timeout to test automatic deletion.
    let mut config = push::OrderedConfig {
        deliver_subject: flow.new_inbox(),
        filter_subject: format!(
            "ck.{}.event.module_gold_b.abandoned.v1",
            plan.account.account()
        ),
        ..Default::default()
    }
    .into_consumer_config();
    config.inactive_threshold = Duration::from_secs(2);
    let consumer = stream.create_consumer(config).await.unwrap();
    let consumer_name = consumer.cached_info().name.clone();
    drop(consumer);
    let bus_stream = jetstream::new(bus).get_stream(&name).await.unwrap();
    assert!(
        bus_stream
            .get_consumer::<push::Config>(&consumer_name)
            .await
            .is_ok(),
        "consumer must exist before inactivity expires"
    );
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        match bus_stream
            .get_consumer::<push::Config>(&consumer_name)
            .await
        {
            Ok(_) => {}
            Err(error) => {
                assert!(
                    error.to_string().contains("consumer")
                        && error.to_string().contains("not found"),
                    "unexpected cleanup probe error: {error:?}"
                );
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "abandoned ordered consumer outlived inactive_threshold"
        );
        sleep(Duration::from_millis(250)).await;
    }
}
