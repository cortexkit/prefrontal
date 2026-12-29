use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex as StdMutex;

use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use tokio::sync::Notify;

use super::*;
use crate::callosum_consumer::{PushRouteEnvironment, PushTargetsLookup, PushTargetsLookupFuture};
use crate::push_sender::{PushFuture, PushSubmission, PushTransport};
use crate::runtime_tests::others::push_auth::{
    lab_phone, open_v2, test_store, LabVault, Roster, MAC_SENDER_KEY_ID, MAC_SENDER_PK,
};

const START: i64 = 1_800_000_000_000;
const EXPIRES: i64 = START + 290_123;
const REF: &str = "3f2a9c41d07b5e86a1c4f9e20d6b7a53";
const PHONE: &str = "a3c9e1f05b7d2468ac0e13579bdf0246";
const OTHER_PHONE: &str = "b4d0f2a16c8e3579bd1f2468ace01357";
const UNKNOWN_PHONE: &str = "c5e1a3b27d9f468ace02357bdf135792";
const COMPUTER: &str = "22f952e0e97bf8e1ae553cec603b0dc30157d1f6c554c7070286474027ff0800";

#[test]
fn submit_wire_matches_connected_devices_and_cloud() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/push-confirmation-waiting-v1/submit-wire.json"
    ))
    .unwrap();
    let callosum = &vectors["callosum"];
    let now: i64 = callosum["now_ms"].as_str().unwrap().parse().unwrap();
    let withdrawal_now: i64 = callosum["withdrawal_now_ms"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let mut submission = PushSubmission {
        target_x25519_pubkey_hex: "ab".repeat(32),
        environment: PushRouteEnvironment::Sandbox,
        kind: PushKind::ConfirmationWaiting {
            expires_at_ms: 1_800_000_290_456,
        },
        collapse_id: "confirmation:7640d2f6389a".into(),
        sealed_payload: vec![2; 10],
        interruption_level: "active".into(),
    };
    assert_eq!(
        submission.request_at(now).unwrap().to_string(),
        callosum["waiting"].as_str().unwrap()
    );
    for (expires_at_ms, error) in [
        (now - 1, "params.expires_at_ms must be in the future"),
        (now, "params.expires_at_ms must be in the future"),
        (
            now + 300_001,
            "params.expires_at_ms must be at most 5 minutes ahead",
        ),
    ] {
        submission.kind = PushKind::ConfirmationWaiting { expires_at_ms };
        assert_eq!(submission.request_at(now).unwrap_err(), error);
    }
    submission.kind = PushKind::ConfirmationWaiting {
        expires_at_ms: now + 300_000,
    };
    assert_eq!(
        submission.request_at(now).unwrap()["params"]["expires_at_ms"],
        (now + 300_000).to_string()
    );
    submission.kind = PushKind::ConfirmationRetraction;
    assert_eq!(
        submission.request_at(withdrawal_now).unwrap().to_string(),
        callosum["withdrawal"].as_str().unwrap()
    );

    let cloud = &vectors["cloud"];
    submission.target_x25519_pubkey_hex = "21".repeat(32);
    submission.collapse_id = "confirmation-contract".into();
    submission.kind = PushKind::ConfirmationWaiting {
        expires_at_ms: 1_797_551_836_987,
    };
    submission.sealed_payload[1..].fill(0);
    let now = cloud["now_ms"].as_str().unwrap().parse().unwrap();
    let mut local = submission.request_at(now).unwrap();
    let forwarded = local["params"].as_object_mut().unwrap();
    let target = forwarded.remove("target_x25519_pubkey_hex").unwrap();
    forwarded.insert("x25519_pubkey_hex".into(), target);
    let cloud_body: Value = serde_json::from_str(cloud["waiting"].as_str().unwrap()).unwrap();
    assert_eq!(local["params"], cloud_body);
}

#[derive(Default)]
struct Transport {
    attempts: StdMutex<Vec<PushSubmission>>,
    next_reply: StdMutex<Option<Value>>,
}

impl Transport {
    fn take(&self) -> Vec<PushSubmission> {
        std::mem::take(&mut *self.attempts.lock().unwrap())
    }
}

impl PushTransport for Transport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.attempts.lock().unwrap().push(submission);
        let reply = self.next_reply.lock().unwrap().take();
        Box::pin(async move { reply.unwrap_or_else(|| json!({"ok": true})) })
    }
}

struct Rig {
    manager: ManagerRuntime,
    dir: ScratchDir,
    transport: Arc<Transport>,
    vault: Arc<LabVault>,
}

fn rig() -> Rig {
    let (dir, store) = test_store("confirmation-push");
    acknowledge(&store, PHONE);
    let transport = Arc::new(Transport::default());
    let vault = LabVault::new();
    let manager = runtime(store, &dir, &transport, &vault);
    Rig {
        manager,
        dir,
        transport,
        vault,
    }
}

fn acknowledge(store: &AlfonsoCoreStore, phone: &str) {
    store
        .replace_push_sender_key_acks(
            phone,
            &[MAC_SENDER_KEY_ID.into()],
            None,
            &Default::default(),
            1,
        )
        .unwrap();
}

fn runtime(
    store: Arc<AlfonsoCoreStore>,
    dir: &Path,
    transport: &Arc<Transport>,
    vault: &Arc<LabVault>,
) -> ManagerRuntime {
    let mut manager = ManagerRuntime::new_for_tests(
        store,
        dir.join("subc.json"),
        dir.join("store.sqlite"),
        dir.join("project"),
    );
    manager.push_auth().replace_vault_for_test(vault.clone());
    manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(StdMutex::new(vec![
            lab_phone(PHONE, "Lab phone", 2),
            lab_phone(OTHER_PHONE, "Other lab phone", 2),
        ]))),
        transport.clone(),
    );
    manager
}

/// A request reference shaped like Connected Devices' keyed hash, derived from
/// a readable test name.
fn named(name: &str) -> String {
    format!("{:x}", Sha256::digest(name.as_bytes()))[..32].to_owned()
}

fn waiting(request_ref: &str) -> Value {
    json!({"device": PHONE, "computer": COMPUTER, "computer_name": "Studio",
        "request_ref": request_ref, "expires_at_ms": EXPIRES, "event_ms": START})
}

fn ended(request_ref: &str, at: i64) -> Value {
    json!({"device": PHONE, "request_ref": request_ref, "event_ms": at})
}

async fn call(
    manager: &ManagerRuntime,
    method: &str,
    params: Value,
    at: i64,
) -> Result<Value, ErrorBody> {
    manager
        .dispatch_confirmation_push_at(Some("reserved:callosum"), method, params, &|| at)
        .await
}

#[tokio::test]
async fn production_transport_attempts_delivery_before_expiry() {
    let mut rig = rig();
    rig.manager
        .configure_push_sender_for_test(Arc::new(Roster(StdMutex::new(vec![lab_phone(
            PHONE, "", 1,
        )]))));
    // The real transport validates expiry against the wall clock. The rig's
    // daemon connection file is absent, so submission must schedule a retry.
    let now = crate::clock::now_ms();
    assert!(!rig.dir.join("subc.json").exists());
    let mut request = waiting(REF);
    request["event_ms"] = json!(now);
    request["expires_at_ms"] = json!(now + 240_000);
    let result = call(&rig.manager, WAITING, request, now).await.unwrap();
    assert_eq!(
        result,
        json!({"status":"retry_scheduled", "already_sent":false})
    );
}

#[tokio::test]
async fn once_per_phone_and_request_survives_restart() {
    let Rig {
        manager,
        dir,
        transport,
        vault,
    } = rig();
    acknowledge(&manager.store, OTHER_PHONE);
    let (a, b) = tokio::join!(
        call(&manager, WAITING, waiting(REF), START),
        call(&manager, WAITING, waiting(REF), START),
    );
    assert_eq!(a.unwrap(), json!({"status":"sent", "already_sent":false}));
    assert_eq!(b.unwrap(), json!({"status":"sent", "already_sent":true}));
    assert_eq!(
        transport.take().len(),
        1,
        "duplicate waiting issued a second submit"
    );

    drop(manager);
    let path = dir.join("store.sqlite");
    let store =
        open_migrated_for_tests(&dev_descriptor("confirmation-push", path.to_string_lossy()))
            .unwrap();
    let manager = runtime(Arc::new(store), &dir, &transport, &vault);
    assert_eq!(
        call(&manager, WAITING, waiting(REF), EXPIRES + 1)
            .await
            .unwrap(),
        json!({"status":"sent", "already_sent":true})
    );
    assert!(
        transport.take().is_empty(),
        "reopened store allowed a duplicate submit"
    );

    let mut other = waiting(REF);
    other["device"] = json!(OTHER_PHONE);
    assert_eq!(
        call(&manager, WAITING, other, START).await.unwrap()["already_sent"],
        false
    );
    let [other]: [PushSubmission; 1] = transport
        .take()
        .try_into()
        .expect("one alert for the other phone");
    assert_eq!(
        other.target_x25519_pubkey_hex,
        lab_phone(OTHER_PHONE, "", 1).target_x25519_pubkey_hex
    );
}

#[tokio::test]
async fn restart_resumes_a_withdrawal_persisted_before_submit() {
    let Rig {
        manager,
        dir,
        transport,
        vault,
    } = rig();
    assert_eq!(
        call(&manager, WAITING, waiting(REF), START).await.unwrap()["status"],
        "sent"
    );
    assert_eq!(transport.take().len(), 1);
    let end = START + 1;
    assert!(manager
        .store
        .end_confirmation_push(PHONE, REF, end, end)
        .unwrap());
    drop(manager);
    let path = dir.join("store.sqlite");
    let store =
        open_migrated_for_tests(&dev_descriptor("confirmation-push", path.to_string_lossy()))
            .unwrap();
    let manager = runtime(Arc::new(store), &dir, &transport, &vault);
    manager
        .redispatch_confirmation_pushes(&|| end)
        .await
        .unwrap();
    assert_eq!(
        transport.take().len(),
        1,
        "the interrupted withdrawal was not submitted"
    );
    for _ in 0..2 {
        assert_eq!(
            call(&manager, ENDED, ended(REF, end), end).await.unwrap(),
            json!({"status":"withdrawn", "already_sent":true})
        );
    }
    assert!(transport.take().is_empty());
}

#[tokio::test]
async fn withdrawal_stops_retry_before_first_send_succeeds() {
    let rig = rig();
    rig.vault.down.store(true, Ordering::SeqCst);
    assert_eq!(
        call(&rig.manager, WAITING, waiting(REF), START)
            .await
            .unwrap()["status"],
        "retry_scheduled"
    );
    assert_eq!(
        rig.manager
            .store
            .due_confirmation_pushes(START + RETRY_DELAY_MS, 8)
            .unwrap()
            .len(),
        1
    );
    let end = START + 1;
    assert_eq!(
        call(&rig.manager, ENDED, ended(REF, end), end)
            .await
            .unwrap()["status"],
        "not_sent"
    );
    rig.vault.down.store(false, Ordering::SeqCst);
    let tick = START + RETRY_DELAY_MS;
    rig.manager
        .redispatch_confirmation_pushes(&|| tick)
        .await
        .unwrap();
    assert!(
        rig.transport.take().is_empty(),
        "withdrawn request reached transport on retry"
    );
    assert_eq!(
        call(&rig.manager, WAITING, waiting(REF), tick)
            .await
            .unwrap(),
        json!({"status":"withdrawn", "already_sent":true})
    );
}

struct HeldLookup {
    entered: Notify,
    release: Notify,
}

#[tokio::test]
async fn alert_cannot_submit_when_its_deadline_passes_during_prepare() {
    let mut rig = rig();
    let held = Arc::new(HeldLookup {
        entered: Notify::new(),
        release: Notify::new(),
    });
    rig.manager
        .configure_push_sender_transport_for_test(held.clone(), rig.transport.clone());
    let clock = AtomicI64::new(START);
    let now = || clock.load(Ordering::SeqCst);
    let send = rig.manager.dispatch_confirmation_push_at(
        Some("reserved:callosum"),
        WAITING,
        waiting(REF),
        &now,
    );
    tokio::pin!(send);
    tokio::select! {
        _ = held.entered.notified() => {},
        response = &mut send => panic!("alert returned before lookup was released: {response:?}"),
    }
    clock.store(EXPIRES, Ordering::SeqCst);
    held.release.notify_one();
    assert_eq!(send.await.unwrap()["status"], "not_sent");
    assert!(rig.transport.take().is_empty());
}

impl PushTargetsLookup for HeldLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(vec![lab_phone(PHONE, "", 1)])
        })
    }
}

#[tokio::test]
async fn ending_during_alert_submit_waits_for_acceptance_then_retracts_once() {
    #[derive(Default)]
    struct InFlight {
        sent: StdMutex<Vec<PushSubmission>>,
        started: Notify,
        accepted: Notify,
    }
    impl PushTransport for InFlight {
        fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
            let alert = matches!(submission.kind, PushKind::ConfirmationWaiting { .. });
            self.sent.lock().unwrap().push(submission);
            Box::pin(async move {
                if alert {
                    self.started.notify_one();
                    self.accepted.notified().await;
                }
                json!({"ok":true})
            })
        }
    }
    let mut rig = rig();
    let transport = Arc::new(InFlight::default());
    rig.manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(StdMutex::new(vec![lab_phone(
            PHONE,
            "Lab phone",
            2,
        )]))),
        transport.clone(),
    );
    let send = call(&rig.manager, WAITING, waiting(REF), START);
    tokio::pin!(send);
    tokio::select! {
        _ = transport.started.notified() => {},
        response = &mut send => panic!("alert returned before transport acceptance: {response:?}"),
    }
    let end = call(&rig.manager, ENDED, ended(REF, START + 1), START + 1);
    tokio::pin!(end);
    assert!(futures_util::poll!(&mut end).is_pending());
    let row = || {
        rig.manager
            .store
            .confirmation_push(PHONE, REF)
            .unwrap()
            .unwrap()
    };
    assert_eq!(row().ended_event_ms, Some(START + 1));
    assert_eq!(row().waiting_outcome, "submit_indeterminate");
    assert_eq!(transport.sent.lock().unwrap().len(), 1);
    transport.accepted.notify_one();
    assert_eq!(send.await.unwrap()["status"], "withdrawn");
    assert_eq!(end.await.unwrap()["status"], "withdrawn");
    assert_eq!(row().waiting_outcome, "sent");
    assert_eq!(row().ended_outcome.as_deref(), Some("withdrawn"));
    assert_eq!(
        call(&rig.manager, ENDED, ended(REF, START + 1), START + 2)
            .await
            .unwrap()["status"],
        "withdrawn"
    );
    let sent = transport.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].kind.hosted_kind(), "confirmation_waiting");
    assert_eq!(sent[1].kind.hosted_kind(), "retraction");
    assert_eq!(sent[0].collapse_id, sent[1].collapse_id);
    assert_eq!(
        sent[0].target_x25519_pubkey_hex,
        sent[1].target_x25519_pubkey_hex
    );
}

#[tokio::test]
async fn withdrawal_during_prepare_blocks_submit_and_tombstones_an_unseen_alert() {
    let mut rig = rig();
    let held = Arc::new(HeldLookup {
        entered: Notify::new(),
        release: Notify::new(),
    });
    rig.manager
        .configure_push_sender_transport_for_test(held.clone(), rig.transport.clone());

    let send = call(&rig.manager, WAITING, waiting(REF), START);
    tokio::pin!(send);
    tokio::select! {
        _ = held.entered.notified() => {},
        response = &mut send => panic!("alert returned before lookup was released: {response:?}"),
    }
    let end = call(&rig.manager, ENDED, ended(REF, START + 1), START + 1);
    tokio::pin!(end);
    assert!(futures_util::poll!(&mut end).is_pending());
    let row = rig
        .manager
        .store
        .confirmation_push(PHONE, REF)
        .unwrap()
        .unwrap();
    assert_eq!(row.ended_event_ms, Some(START + 1));
    held.release.notify_one();
    assert_eq!(send.await.unwrap()["status"], "withdrawn");
    assert_eq!(end.await.unwrap()["status"], "not_sent");
    assert!(
        rig.transport.take().is_empty(),
        "a sealed alert slipped past the recorded withdrawal"
    );

    call(
        &rig.manager,
        ENDED,
        ended(&named("not-yet-queued"), START + 2),
        START + 2,
    )
    .await
    .unwrap();
    assert_eq!(
        call(
            &rig.manager,
            WAITING,
            waiting(&named("not-yet-queued")),
            START + 3
        )
        .await
        .unwrap()["status"],
        "withdrawn"
    );
}

#[tokio::test]
async fn retries_only_definite_failures_before_expiry() {
    let rig = rig();
    *rig.transport.next_reply.lock().unwrap() = Some(
        json!({"ok":false,"retryable":true,"error":"upstream_unavailable","retry_after_ms":90_000}),
    );
    let reply = call(&rig.manager, WAITING, waiting(REF), START)
        .await
        .unwrap();
    assert_eq!(reply["status"], "retry_scheduled");
    assert_eq!(rig.transport.take().len(), 1);
    rig.manager
        .redispatch_confirmation_pushes(&|| START + 89_999)
        .await
        .unwrap();
    assert!(rig.transport.take().is_empty());
    rig.manager
        .redispatch_confirmation_pushes(&|| START + 90_000)
        .await
        .unwrap();
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(
        call(&rig.manager, WAITING, waiting(REF), START + 90_001)
            .await
            .unwrap(),
        json!({"status":"sent", "already_sent":true})
    );
    assert!(rig.transport.take().is_empty());

    *rig.transport.next_reply.lock().unwrap() =
        Some(json!({"ok":false,"retryable":true,"error":"upstream_indeterminate"}));
    assert_eq!(
        call(&rig.manager, WAITING, waiting(&named("ambiguous")), START)
            .await
            .unwrap()["status"],
        "submit_indeterminate"
    );
    let alert = rig.transport.take().pop().unwrap();
    rig.manager
        .redispatch_confirmation_pushes(&|| START + RETRY_DELAY_MS)
        .await
        .unwrap();
    assert!(rig.transport.take().is_empty());
    let at = EXPIRES + 1;
    assert_eq!(
        call(&rig.manager, ENDED, ended(&named("ambiguous"), at), at)
            .await
            .unwrap()["status"],
        "withdrawn"
    );
    assert_eq!(rig.transport.take()[0].collapse_id, alert.collapse_id);

    rig.vault.down.store(true, Ordering::SeqCst);
    assert_eq!(
        call(&rig.manager, WAITING, waiting(&named("expiring")), START)
            .await
            .unwrap()["status"],
        "retry_scheduled"
    );
    rig.vault.down.store(false, Ordering::SeqCst);
    rig.manager
        .redispatch_confirmation_pushes(&|| EXPIRES)
        .await
        .unwrap();
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        call(&rig.manager, WAITING, waiting(&named("expiring")), EXPIRES)
            .await
            .unwrap()["status"],
        "not_sent"
    );

    let cutoff = EXPIRES + 24 * 60 * 60_000;
    rig.manager
        .redispatch_confirmation_pushes(&|| cutoff - 1)
        .await
        .unwrap();
    assert!(rig
        .manager
        .store
        .confirmation_push(PHONE, &named("expiring"))
        .unwrap()
        .is_some());
    rig.manager
        .redispatch_confirmation_pushes(&|| cutoff)
        .await
        .unwrap();
    assert!(rig
        .manager
        .store
        .confirmation_push(PHONE, &named("expiring"))
        .unwrap()
        .is_none());
}

async fn sample(
    rig: &Rig,
    tag: &str,
    principal: Option<&str>,
    method: &str,
    params: Value,
    at: i64,
) -> Value {
    let reply = rig
        .manager
        .dispatch_confirmation_push_at(principal, method, params.clone(), &|| at)
        .await;
    let reply = match reply {
        Ok(result) => json!({"result":result}),
        Err(error) => json!({"error":error}),
    };
    let submits: Vec<_> = rig.transport.take().into_iter().map(|submission| {
        assert_eq!(submission.sealed_payload[0], cortexkit_push_seal::VERSION_AUTH);
        assert!(submission.collapse_id.len() <= 64 && submission.collapse_id.bytes().all(|b| (0x20..=0x7e).contains(&b)));
        json!({"plaintext":open_v2(&submission, MAC_SENDER_PK), "submit":submission.request().unwrap()})
    }).collect();
    json!({"tag":tag, "principal":principal, "now_ms":at, "request":{"method":method,"params":params}, "reply":reply, "submits":submits})
}

#[tokio::test]
async fn confirmation_push_real_handler_samples() {
    use base64::Engine as _;

    let rig = rig();
    let callosum = Some("reserved:callosum");
    let mut cases = Vec::new();
    cases.push(sample(&rig, "send", callosum, WAITING, waiting(REF), START).await);
    let alert = &cases[0]["submits"][0];
    let collapse = alert["submit"]["params"]["collapse_id"].clone();
    assert_eq!(
        alert["plaintext"],
        json!({"kind":"confirmation_waiting", "computer": COMPUTER,
        "computer_name":"Studio", "request_ref": REF, "expires_at_ms": EXPIRES,
        "eventAtMs": START, "notificationId": collapse})
    );
    assert_eq!(
        alert["submit"]["params"]["expires_at_ms"],
        EXPIRES.to_string()
    );
    assert_eq!(alert["submit"]["params"]["environment"], "production");
    assert_eq!(alert["submit"]["params"]["kind"], "confirmation_waiting");
    cases.push(
        sample(
            &rig,
            "repeated_send",
            callosum,
            WAITING,
            waiting(REF),
            START + 1,
        )
        .await,
    );

    let at = START + 2;
    cases.push(
        sample(
            &rig,
            "withdraw_before_deadline",
            callosum,
            ENDED,
            ended(REF, at),
            at,
        )
        .await,
    );
    assert_eq!(
        cases[2]["submits"][0]["submit"]["params"]["collapse_id"],
        collapse
    );
    cases.push(
        sample(
            &rig,
            "repeated_withdrawal",
            callosum,
            ENDED,
            ended(REF, at),
            at,
        )
        .await,
    );

    let late = &named("late-withdrawal");
    call(&rig.manager, WAITING, waiting(late), START)
        .await
        .unwrap();
    let late_collapse = rig.transport.take().pop().unwrap().collapse_id;
    let at = EXPIRES + 1;
    cases.push(
        sample(
            &rig,
            "withdraw_after_deadline",
            callosum,
            ENDED,
            ended(late, at),
            at,
        )
        .await,
    );
    let late_submit = &cases[4]["submits"][0]["submit"]["params"];
    assert_eq!(late_submit["collapse_id"], late_collapse);
    assert_ne!(late_submit["collapse_id"], collapse);
    assert_eq!(late_submit["kind"], "retraction");
    assert!(late_submit.get("expires_at_ms").is_none());

    let pending = &named("waiting-for-vault");
    rig.vault.down.store(true, Ordering::SeqCst);
    call(&rig.manager, WAITING, waiting(pending), START)
        .await
        .unwrap();
    let at = START + 1;
    cases.push(
        sample(
            &rig,
            "withdraw_before_first_success",
            callosum,
            ENDED,
            ended(pending, at),
            at,
        )
        .await,
    );
    rig.vault.down.store(false, Ordering::SeqCst);

    let mut unknown = waiting(&named("no-registration"));
    unknown["device"] = json!(UNKNOWN_PHONE);
    cases.push(sample(&rig, "device_unknown", callosum, WAITING, unknown, START).await);
    let mut unacknowledged = waiting(&named("unacknowledged"));
    unacknowledged["device"] = json!(OTHER_PHONE);
    cases.push(
        sample(
            &rig,
            "no_acknowledged_key",
            callosum,
            WAITING,
            unacknowledged,
            START,
        )
        .await,
    );
    let mut too_far = waiting(&named("too-far"));
    too_far["expires_at_ms"] = json!(START + 300_001);
    cases.push(
        sample(
            &rig,
            "expiry_out_of_range",
            callosum,
            WAITING,
            too_far,
            START,
        )
        .await,
    );
    cases.push(
        sample(
            &rig,
            "expiry_not_future",
            callosum,
            WAITING,
            waiting(&named("expired")),
            EXPIRES,
        )
        .await,
    );
    for (tag, computer) in [
        ("computer_key_too_long", format!("{COMPUTER}9")),
        ("computer_key_uppercase", COMPUTER.to_uppercase()),
    ] {
        let mut malformed = waiting(&named(tag));
        malformed["computer"] = json!(computer);
        cases.push(sample(&rig, tag, callosum, WAITING, malformed, START).await);
    }
    let mut not_fingerprint = waiting(&named("device_not_fingerprint"));
    not_fingerprint["device"] = json!("lab-phone");
    cases.push(
        sample(
            &rig,
            "device_not_fingerprint",
            callosum,
            WAITING,
            not_fingerprint,
            START,
        )
        .await,
    );
    cases.push(
        sample(
            &rig,
            "request_ref_not_hex",
            callosum,
            WAITING,
            waiting("opaque-reference"),
            START,
        )
        .await,
    );
    cases.push(
        sample(
            &rig,
            "refused_caller",
            Some("reserved:basal"),
            WAITING,
            waiting(&named("forbidden")),
            START,
        )
        .await,
    );
    cases.push(
        sample(
            &rig,
            "refused_withdrawal_caller",
            None,
            ENDED,
            ended(REF, at),
            at,
        )
        .await,
    );

    if let Some(output) = std::env::var_os("UPDATE_CONFIRMATION_PUSH_SAMPLES") {
        std::fs::write(output, serde_json::to_string_pretty(&cases).unwrap() + "\n").unwrap();
        return;
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/push-confirmation-waiting-v1/samples.json");
    let mut saved: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    for (saved_case, current) in saved.iter_mut().zip(&mut cases) {
        let tag = saved_case["tag"].clone();
        let saved_submits = saved_case["submits"].as_array_mut().unwrap();
        let current_submits = current["submits"].as_array_mut().unwrap();
        for (saved_submit, current_submit) in saved_submits.iter_mut().zip(current_submits) {
            let saved_plaintext = &saved_submit["plaintext"];
            let frame = base64::engine::general_purpose::STANDARD
                .decode(
                    saved_submit["submit"]["params"]["sealed_payload_base64"]
                        .as_str()
                        .unwrap(),
                )
                .unwrap();
            let opened = cortexkit_push_seal::open_auth(
                &crate::push_auth::lower_hex_bytes(
                    crate::runtime_tests::others::push_auth::PHONE_SK,
                )
                .unwrap(),
                &crate::push_auth::lower_hex_bytes(MAC_SENDER_PK).unwrap(),
                &frame,
            )
            .expect("saved sample opens in Auth mode");
            assert_eq!(
                serde_json::from_slice::<Value>(&opened).unwrap(),
                *saved_plaintext,
                "{tag}"
            );
            for submit in [saved_submit, current_submit] {
                submit["submit"]["params"]
                    .as_object_mut()
                    .unwrap()
                    .remove("sealed_payload_base64");
            }
        }
    }
    assert_eq!(saved, cases);
}
