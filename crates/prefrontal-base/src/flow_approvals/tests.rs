use super::*;
use crate::basal_core_client::BasalCoreDialer;
use crate::flow_relay::{FlowCallFailure, FlowRoute};
use crate::{route_open::RouteOpenFailure, BoxFuture};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, Semaphore};

macro_rules! vector {
    ($file:literal) => {
        include_str!(concat!(
            "../../../../test-vectors/flow-version-changed-v1/",
            $file
        ))
    };
}

struct Vector(Value);
impl BasalCoreDialer for Vector {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(Arc::new(Self(self.0.clone())) as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Vector {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = if self.0["request"].get("event_name").is_some() {
                "events_get"
            } else {
                "flow.revoked_install_ids"
            };
            assert_eq!(request, json!({"method":method,"params":self.0["request"]}));
            Ok(serde_json::to_vec(&json!({"result": self.0["reply"]})).unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn client(vector: &str) -> BasalCoreClient {
    BasalCoreClient::new(Arc::new(Vector(serde_json::from_str(vector).unwrap())))
}

fn notice(bytes: &str) -> (Message, Vec<u8>) {
    let raw: Value = serde_json::from_str(bytes).unwrap();
    let mut headers: cortexkit_bus_trait::Headers =
        serde_json::from_value(raw["headers"].clone()).unwrap();
    let message = Message {
        subject: raw["subject"].as_str().unwrap().into(),
        id: headers.remove("Nats-Msg-Id").unwrap(),
        digest: headers["Ck-Content-Digest"].parse().unwrap(),
        headers,
    };
    (
        message,
        raw["payload"].as_str().unwrap().as_bytes().to_vec(),
    )
}

fn attach_without_refill(list: &Arc<RevokedInstalls>) -> RevocationDelivery {
    list.state.write().unwrap().deliveries += 1;
    RevocationDelivery(Arc::clone(list))
}

pub(crate) async fn ready_cache() -> (Arc<RevokedInstalls>, RevocationDelivery) {
    let list = Arc::new(RevokedInstalls::default());
    let delivery = attach_without_refill(&list);
    list.refill(
        &client(r#"{"request":{},"reply":{"install_ids":[],"next":null}}"#),
        0,
    )
    .await
    .unwrap();
    (list, delivery)
}

pub(crate) async fn revoked_event() -> VersionChange {
    let (revoked, payload) = notice(vector!("revoked-event.json"));
    read_version_change(
        &client(vector!("revoked-events-get.json")),
        &revoked,
        Some(&payload),
    )
    .await
    .unwrap()
}

pub(crate) fn revoked_notice() -> (Message, Vec<u8>) {
    notice(vector!("revoked-event.json"))
}

pub(crate) fn revoked_fetcher() -> BasalCoreClient {
    client(vector!("revoked-events-get.json"))
}

#[tokio::test]
async fn catalog_flow_version_changed_decodes_without_pack_members() {
    let flow_id = "example--hello-flow";
    let event_key = "example--hello-flow:3:1";
    let code_hash = "a".repeat(64);
    let body = json!({
        "kind":"package", "flow_id":flow_id, "version":3, "code_hash":code_hash,
        "install_id":"catalog-install", "state":"active", "at_ms":100, "seq":1
    })
    .to_string();
    let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    let mut raw: Value = serde_json::from_str(vector!("active-event.json")).unwrap();
    raw["headers"]["Ck-Content-Digest"] = json!(digest);
    raw["headers"]["Nats-Msg-Id"] = json!(event_key);
    raw["headers"]["flow_id"] = json!(flow_id);
    let (message, payload) = notice(&raw.to_string());
    let fetch = json!({
        "request":{"event_key":event_key,"event_name":VERSION_EVENT,"version":1},
        "reply":{"body":body,"digest":digest,"event_key":event_key,"event_name":VERSION_EVENT,"published_at":100}
    });
    let change = read_version_change(&client(&fetch.to_string()), &message, Some(&payload))
        .await
        .unwrap();
    assert_eq!(change.kind, VersionKind::Package);
    assert_eq!(change.state, VersionState::Active);
    assert_eq!(change.flow_id, flow_id);
    assert_eq!(change.version, 3);
    assert_eq!(change.install_id, "catalog-install");
    assert_eq!(change.code_hash, code_hash);
}

#[tokio::test]
async fn tagged_flow_version_changed_vectors_are_verified_before_revocation() {
    let files = [
        ("active-event.json", vector!("active-event.json")),
        ("active-events-get.json", vector!("active-events-get.json")),
        ("revoked-event.json", vector!("revoked-event.json")),
        (
            "revoked-events-get.json",
            vector!("revoked-events-get.json"),
        ),
        ("refill.json", vector!("refill.json")),
    ];
    let hashes: String = files
        .into_iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    assert_eq!(hashes, vector!("SHA256SUMS"));

    let (active, payload) = notice(vector!("active-event.json"));
    let active = read_version_change(
        &client(vector!("active-events-get.json")),
        &active,
        Some(&payload),
    )
    .await
    .unwrap();
    assert_eq!(
        (active.kind, active.state, active.version, active.seq),
        (VersionKind::Flow, VersionState::Active, 1, 1)
    );
    let (revoked, payload) = notice(vector!("revoked-event.json"));
    let revoked = read_version_change(
        &client(vector!("revoked-events-get.json")),
        &revoked,
        Some(&payload),
    )
    .await
    .unwrap();
    assert_eq!((revoked.state, revoked.seq), (VersionState::Revoked, 2));
    assert_eq!(active.install_id, revoked.install_id);

    let list = Arc::new(RevokedInstalls::default());
    let _delivery = attach_without_refill(&list);
    list.refill(
        &client(r#"{"request":{},"reply":{"install_ids":[],"next":null}}"#),
        0,
    )
    .await
    .unwrap();
    list.apply(&active);
    assert_eq!(list.check(Some("daily-install")), Ok(()));
    list.apply(&revoked);
    assert_eq!(
        list.check(Some("daily-install")),
        Err("sink_install_revoked")
    );
    list.apply(&active);
    assert_eq!(
        list.check(Some("daily-install")),
        Err("sink_install_revoked")
    );

    let seeded = Arc::new(RevokedInstalls::default());
    assert_eq!(
        seeded.check(Some("daily-install")),
        Err("sink_revocations_unavailable")
    );
    let _delivery = attach_without_refill(&seeded);
    seeded
        .refill(&client(vector!("refill.json")), 0)
        .await
        .unwrap();
    assert_eq!(
        seeded.check(Some("daily-install")),
        Err("sink_install_revoked")
    );
}

#[derive(Default)]
struct RestartingBasal(AtomicBool);

impl BasalCoreDialer for RestartingBasal {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async {
            if self.0.load(Ordering::Relaxed) {
                Ok(Arc::new(Vector(
                    serde_json::from_str(vector!("refill.json")).unwrap(),
                )) as Arc<dyn FlowRoute>)
            } else {
                Err(RouteOpenFailure::ConnectionLost {
                    message: "Basal is restarting".into(),
                })
            }
        })
    }
}

async fn until_write_admitted(list: &RevokedInstalls) -> tokio::time::Instant {
    loop {
        match list.while_unrevoked(Some("live-install"), true, || ()) {
            Ok(()) => return tokio::time::Instant::now(),
            Err(reason) => assert_eq!(reason, "sink_revocations_unavailable"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn revocation_refill_after_basal_restart_beats_the_five_second_recovery_pass() {
    use tokio::time::{interval, sleep, timeout, Instant};

    let basal = Arc::new(RestartingBasal::default());
    let list = Arc::new(RevokedInstalls::default());
    let client = Arc::new(BasalCoreClient::new(basal.clone()));
    let _delivery = list.attach_delivery(&client);

    let periodic_only = Arc::new(RevokedInstalls::default());
    let _periodic_delivery = attach_without_refill(&periodic_only);
    let mut ticks = interval(Duration::from_secs(5));
    let sweep = tokio::spawn({
        let periodic_only = Arc::clone(&periodic_only);
        let basal = basal.clone();
        async move {
            let client = BasalCoreClient::new(basal.clone());
            // With only the five-second recovery pass, there was no refill while Basal was absent.
            loop {
                ticks.tick().await;
                if basal.0.load(Ordering::Relaxed) {
                    periodic_only.refill(&client, 0).await.unwrap();
                    break;
                }
            }
        }
    });

    sleep(Duration::from_millis(10_050)).await;
    assert_eq!(
        list.while_unrevoked(Some("live-install"), true, || -> () {
            panic!("write admitted while down")
        }),
        Err("sink_revocations_unavailable")
    );
    basal.0.store(true, Ordering::Relaxed);
    let reachable_at = Instant::now();
    let (prompt, periodic) = tokio::join!(
        timeout(Duration::from_secs(1), until_write_admitted(&list)),
        timeout(Duration::from_secs(5), until_write_admitted(&periodic_only)),
    );
    let prompt = prompt.expect("writes must be admitted less than one second after Basal returns")
        - reachable_at;
    let periodic = periodic.unwrap() - reachable_at;
    println!("Recovery after Basal returned: periodic-only {periodic:?}, prompt {prompt:?}");
    assert!(prompt < Duration::from_secs(1));
    assert!(periodic >= Duration::from_millis(4_900));
    assert_eq!(
        list.check(Some("daily-install")),
        Err("sink_install_revoked")
    );
    sweep.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn revocation_refill_after_event_feed_credential_renewal() {
    use tokio::time::{sleep, timeout, Instant};

    let basal = Arc::new(RestartingBasal(AtomicBool::new(true)));
    let client = Arc::new(BasalCoreClient::new(basal));
    let list = Arc::new(RevokedInstalls::default());
    let bound = Duration::from_secs(1);
    let delivery = list.attach_delivery(&client);
    timeout(bound, until_write_admitted(&list)).await.unwrap();

    drop(delivery);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        list.while_unrevoked(Some("live-install"), true, || ()),
        Err("sink_revocations_unavailable")
    );

    let reattached_at = Instant::now();
    let _delivery = list.attach_delivery(&client);
    let admitted_at = timeout(bound, until_write_admitted(&list))
        .await
        .expect("writes must be admitted less than one second after the event feed reattaches");
    let waited = admitted_at - reattached_at;
    println!("Recovery after the event feed reattached: {waited:?}");
    assert!(waited < bound);
}

#[derive(Clone)]
struct HeldRefill {
    calls: mpsc::UnboundedSender<oneshot::Sender<Vec<u8>>>,
    active: Arc<Semaphore>,
}

impl BasalCoreDialer for HeldRefill {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(Arc::new(self.clone()) as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for HeldRefill {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            let _active = self
                .active
                .try_acquire()
                .expect("only one refill at a time");
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"method":"flow.revoked_install_ids","params":{}})
            );
            let (send, receive) = oneshot::channel();
            self.calls.send(send).unwrap();
            Ok(receive.await.unwrap())
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test(start_paused = true)]
async fn invalidation_replaces_a_stalled_refill_and_last_detach_stops_it() {
    use tokio::time::timeout;

    let (send, mut calls) = mpsc::unbounded_channel();
    let client = Arc::new(BasalCoreClient::new(Arc::new(HeldRefill {
        calls: send,
        active: Arc::new(Semaphore::new(1)),
    })));
    let list = Arc::new(RevokedInstalls::default());
    let delivery = list.attach_delivery(&client);
    let bound = Duration::from_millis(100);
    let first = timeout(bound, calls.recv()).await.unwrap().unwrap();
    let second_delivery = list.attach_delivery(&client);
    list.refill_if_needed(&client);
    assert!(timeout(bound, calls.recv()).await.is_err());
    assert!(!first.is_closed());

    let write = || list.while_unrevoked(Some("live-install"), true, || ());
    assert_eq!(write(), Err("sink_revocations_unavailable"));
    list.invalidate(&client);
    let mut restarted = timeout(bound, calls.recv()).await.unwrap().unwrap();
    assert!(first.is_closed());
    assert_eq!(write(), Err("sink_revocations_unavailable"));
    assert_eq!(
        list.check(Some("live-install")),
        Err("sink_revocations_unavailable")
    );
    assert_eq!(
        list.state
            .read()
            .unwrap()
            .refused_writes
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .count,
        2
    );

    drop(second_delivery);
    assert!(!restarted.is_closed());
    drop(delivery);
    timeout(bound, restarted.closed()).await.unwrap();
    list.refill_if_needed(&client);
    assert!(timeout(bound, calls.recv()).await.is_err());

    let _delivery = list.attach_delivery(&client);
    let after_reattach = timeout(bound, calls.recv()).await.unwrap().unwrap();
    after_reattach
        .send(br#"{"result":{"install_ids":["revoked-install"],"next":null}}"#.to_vec())
        .unwrap();
    timeout(bound, until_write_admitted(&list)).await.unwrap();
    assert_eq!(
        list.check(Some("revoked-install")),
        Err("sink_install_revoked")
    );
    assert!(list
        .state
        .read()
        .unwrap()
        .refused_writes
        .lock()
        .unwrap()
        .is_none());
}
