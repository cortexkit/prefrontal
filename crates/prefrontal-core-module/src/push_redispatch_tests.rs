use super::*;
use crate::callosum_consumer::{decode_targets_reply, PushDeviceReadResult};
use crate::push_sender::{PushFuture, PushSubmission, PushTransport};
use crate::runtime_tests::others::push_auth::{
    lab_phone, open_v2, Capture, ClientVaultTarget, Roster, MAC_SENDER_KEY_ID, MAC_SENDER_PK,
};
use crate::test_runtime::push_redispatch::{acknowledge, rig, target_of, Rig};
use serde_json::{json, Value};
use std::sync::Mutex;

#[path = "push_gates_tests.rs"]
mod push_gates_tests;
#[path = "user_notice_push_tests.rs"]
mod user_notice_tests;

const ASK_ID: &str = "ask_redispatch";
const DELIVERY_KEY: &str = "ask_redispatch:revision:1:round:1";

fn record_ask(rig: &Rig) -> prefrontal_core::ask::types::AskRequest {
    record_ask_with_urgency(rig, "normal", true)
}

fn record_ask_with_urgency(
    rig: &Rig,
    urgency: &str,
    blocking: bool,
) -> prefrontal_core::ask::types::AskRequest {
    record_ask_with_policy(
        rig,
        urgency,
        blocking,
        json!({"mode": "block", "effectiveAutonomy": 0.0}),
    )
}

fn record_ask_with_policy(
    rig: &Rig,
    urgency: &str,
    blocking: bool,
    policy: Value,
) -> prefrontal_core::ask::types::AskRequest {
    let input = serde_json::from_value(json!({
        "requestID": ASK_ID, "recipientKind": "user",
        "askerSessionID": "ses_head", "question": "Release plan", "askedAt": 1000,
        "urgency": urgency, "blocking": blocking,
        "silencePolicy": policy
    }))
    .unwrap();
    rig.manager
        .store
        .record_form_with_attachments_and_artifacts(
            &input,
            &json!("Release plan"),
            &json!([{"id":"route", "kind":"text", "title":"Route", "recommended":""}]),
            &[],
            &[],
            0,
        )
        .unwrap()
}

/// The keyed delivery `ask.record` plans, sent the way its dispatch sends it.
async fn deliver(rig: &Rig, ask: &prefrontal_core::ask::types::AskRequest, now: i64) {
    let result = json!({"request": rig.manager.store.ask_wire_projection(ask).unwrap()});
    let plans = crate::push_sender::plan_ask_push_transitions(
        "ask.record",
        &Value::Null,
        &result,
        |id| rig.manager.store.get(id).unwrap(),
        |_, _| false,
    );
    assert_eq!(plans[0].delivery_key.as_deref(), Some(DELIVERY_KEY));
    rig.manager.push_ask_transition(&plans[0], now).await;
}

fn due_at(rig: &Rig, now: i64) -> usize {
    rig.manager
        .store
        .due_push_redispatches(now, 100)
        .unwrap()
        .len()
}

fn statuses(rig: &Rig, device: &str) -> Vec<String> {
    rig.manager
        .store
        .ask_push_receipts(ASK_ID)
        .unwrap()
        .into_iter()
        .filter(|receipt| receipt.device == device)
        .map(|receipt| receipt.apns_status)
        .collect()
}

const LOOKUP_ERROR: &str = "fed_target_unavailable: could not read push device state";

fn fail_lookup(rig: &Rig, phone: &str) {
    let mut targets = rig.roster.0.lock().unwrap();
    let target = targets
        .iter_mut()
        .find(|target| target.fingerprint == phone)
        .unwrap();
    target.push = decode_targets_reply(Ok(json!({"targets":[{
        "fingerprint": phone, "name": target.name,
        "target_x25519_pubkey_hex": target.target_x25519_pubkey_hex,
        "error": {"code": "fed_target_unavailable", "message": "could not read push device state"}
    }]})))
    .unwrap()
    .remove(0)
    .push;
    assert!(matches!(target.push, PushDeviceReadResult::LookupFailed(_)));
}

#[tokio::test]
async fn lookup_retry_stops_after_four_attempts() {
    let rig = rig("lookup-retry-cap", &[("phone-a", "A")]).await;
    let ask = record_ask(&rig);
    fail_lookup(&rig, "phone-a");
    deliver(&rig, &ask, 1_000).await;
    for now in [31_000, 91_000, 211_000] {
        assert_eq!(due_at(&rig, now - 1), 0);
        assert_eq!(due_at(&rig, now), 1);
        assert_eq!(rig.manager.redispatch_due_pushes(now).await, 1);
    }
    assert_eq!(statuses(&rig, "phone-a"), vec![LOOKUP_ERROR; 4]);
    assert_eq!(due_at(&rig, 212_000), 0);
    assert_eq!(rig.manager.redispatch_due_pushes(500_000).await, 0);
    assert_eq!(statuses(&rig, "phone-a").len(), 4);
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn lookup_retries_skip_settled_or_expired_asks() {
    for change in [
        "answered_at",
        "canceled_at",
        "auto_proceeded_at",
        "deadline",
    ] {
        let rig = rig("lookup-settled-ask", &[("phone-a", "A")]).await;
        acknowledge(&rig, "phone-a").await;
        let ask = record_ask(&rig);
        fail_lookup(&rig, "phone-a");
        deliver(&rig, &ask, 1_000).await;
        assert_eq!(due_at(&rig, 31_000), 1);
        let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
        if change == "deadline" {
            conn.execute(
                "UPDATE ask_requests SET silence_policy_json=?1 WHERE request_id=?2",
                rusqlite::params![
                    json!({"mode":"veto_window","waitUntil":2000,"effectiveAutonomy":0.5})
                        .to_string(),
                    ASK_ID
                ],
            )
            .unwrap();
        } else {
            conn.execute(
                &format!("UPDATE ask_requests SET {change}=2000 WHERE request_id=?1"),
                [ASK_ID],
            )
            .unwrap();
        }
        *rig.roster.0.lock().unwrap() = vec![lab_phone("phone-a", "A", 1)];
        assert_eq!(
            rig.manager.redispatch_due_pushes(31_000).await,
            0,
            "{change}"
        );
        assert!(rig.transport.take().is_empty(), "{change}");
        assert_eq!(due_at(&rig, 31_000), 0, "{change}");
    }
}

#[tokio::test]
async fn only_an_unknown_device_state_schedules_retries() {
    for (push, retries) in [
        (Some(json!({"state":"unknown"})), 1),
        (Some(json!({"state":"no_device"})), 0),
        (Some(json!({"state":"needs_reenrollment"})), 0),
        (Some(json!({"state":"no_route"})), 0),
        (None, 0),
    ] {
        let rig = rig("lookup-nonretryable", &[("phone-a", "A")]).await;
        let ask = record_ask(&rig);
        rig.roster.0.lock().unwrap()[0].push = decode_targets_reply(Ok(json!({"targets":[{
            "fingerprint":"phone-a", "name":"A", "target_x25519_pubkey_hex":target_of("phone-a"), "push":push
        }]}))).unwrap().remove(0).push;
        deliver(&rig, &ask, 1_000).await;
        assert_eq!(due_at(&rig, 31_000), retries, "{push:?}");
        assert!(rig.transport.take().is_empty());
    }
}

#[tokio::test]
async fn missing_first_delivery_is_swept_once_only_after_sixty_seconds() {
    let rig = rig("push-missing-first", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    record_ask_with_urgency(&rig, "normal", false);
    assert!(rig
        .manager
        .store
        .ask_push_receipts(ASK_ID)
        .unwrap()
        .is_empty());
    for now in [60_999, 61_000] {
        assert_eq!(rig.manager.redispatch_due_pushes(now).await, 0);
        assert!(rig.transport.take().is_empty());
    }
    assert_eq!(rig.manager.redispatch_due_pushes(61_001).await, 1);
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(open_v2(&sent[0], MAC_SENDER_PK)["askId"], ASK_ID);
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);
    assert_eq!(rig.manager.redispatch_due_pushes(10_000_000).await, 0);
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn partial_receipt_failure_leaves_the_whole_delivery_recoverable() {
    let name = "push-receipt-batch";
    let rig = rig(name, &[("phone-a", "A"), ("phone-b", "B")]).await;
    for phone in ["phone-a", "phone-b"] {
        acknowledge(&rig, phone).await;
    }
    let ask = record_ask(&rig);
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER refuse_b BEFORE INSERT ON ask_push_delivery
        WHEN NEW.device='phone-b' BEGIN SELECT RAISE(ABORT, 'receipt unavailable'); END;",
    )
    .unwrap();
    rig.transport
        .retryable
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(rig.transport.take().len(), 2);
    assert!(rig
        .manager
        .store
        .ask_push_receipts(ASK_ID)
        .unwrap()
        .is_empty());

    conn.execute_batch("DROP TRIGGER refuse_b").unwrap();
    drop(conn);
    rig.transport.retryable.lock().unwrap().clear();
    let rig = rig.restart(name);
    assert_eq!(rig.manager.redispatch_due_pushes(61_001).await, 1);
    assert_eq!(statuses(&rig, "phone-b"), ["200"]);
}

#[tokio::test]
async fn low_nonblocking_missing_first_delivery_is_never_swept() {
    let rig = rig("push-missing-low", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    record_ask_with_urgency(&rig, "low", false);
    for now in [61_001, 10_000_000] {
        assert_eq!(rig.manager.redispatch_due_pushes(now).await, 0);
    }
    assert!(rig.transport.take().is_empty());
    assert!(rig
        .manager
        .store
        .ask_push_receipts(ASK_ID)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn answered_or_cancelled_missing_first_deliveries_are_not_swept() {
    for answered in [false, true] {
        let rig = rig("push-missing-settled", &[("phone-a", "iPhone")]).await;
        acknowledge(&rig, "phone-a").await;
        record_ask(&rig);
        if answered {
            rig.manager
                .store
                .persist_form_answers_by_at_revision(
                    ASK_ID,
                    &json!({"route": "ship"}),
                    2000,
                    None,
                    Some(1),
                )
                .unwrap();
            assert_eq!(
                rig.manager.store.get(ASK_ID).unwrap().unwrap().answered_at,
                Some(2000)
            );
        } else {
            AskStore::mark_pending_canceled_by_request_id(rig.manager.store.as_ref(), ASK_ID, 2000)
                .unwrap();
        }
        assert_eq!(rig.manager.redispatch_due_pushes(61_001).await, 0);
        assert!(rig.transport.take().is_empty());
        assert!(rig
            .manager
            .store
            .ask_push_receipts(ASK_ID)
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn expired_missing_first_delivery_is_not_swept_before_auto_proceed_is_recorded() {
    let rig = rig("push-missing-expired", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    record_ask_with_policy(
        &rig,
        "normal",
        false,
        json!({"mode": "veto_window", "waitUntil": 61_001, "effectiveAutonomy": 0.5}),
    );
    assert_eq!(rig.manager.redispatch_due_pushes(61_001).await, 0);
    assert!(rig.transport.take().is_empty());
    assert!(rig
        .manager
        .store
        .ask_push_receipts(ASK_ID)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn missing_first_sweep_racing_the_first_send_delivers_once() {
    let rig = rig("push-missing-race", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    let ((), recovered) = tokio::join!(
        biased;
        deliver(&rig, &ask, 61_001),
        rig.manager.redispatch_due_pushes(61_001),
    );
    assert!(recovered <= 1);
    assert_eq!(
        rig.vault.seals.load(Ordering::SeqCst),
        2,
        "both paths prepared before either receipt was committed"
    );
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);
    assert_eq!(rig.manager.redispatch_due_pushes(10_000_000).await, 0);
    assert!(rig.transport.take().is_empty());
}

#[test]
fn delivery_no_submission_paths_log_one_reason_per_revision() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "push_redispatch::tests::delivery_no_submission_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines = stderr
        .lines()
        .filter(|line| line.starts_with("[push] delivery "))
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 5, "{stderr}");
    for (revision, reason) in [
        (1, "receipt_read_failed"),
        (2, "form_read_failed"),
        (3, "empty_roster"),
        (4, "seal_unavailable:vault_unavailable"),
        (5, "receipt_write_failed"),
    ] {
        let key = format!("{ASK_ID}:revision:{revision}:round:1");
        let matching = lines
            .iter()
            .filter(|line| line.contains(&key))
            .collect::<Vec<_>>();
        assert_eq!(matching.len(), 1, "{stderr}");
        assert!(matching[0].contains(reason), "{stderr}");
    }
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn delivery_no_submission_logging_fixture() {
    static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    for revision in 1..=5 {
        let phones = if revision == 3 {
            &[][..]
        } else {
            &[("phone-a", "iPhone")][..]
        };
        let rig = rig("push-no-submission-log", phones).await;
        acknowledge(&rig, "phone-a").await;
        let ask = record_ask(&rig);
        rusqlite::Connection::open(rig._dir.join("store.sqlite"))
            .unwrap()
            .execute(
                "UPDATE ask_requests SET revision=?1 WHERE request_id=?2",
                rusqlite::params![revision, ASK_ID],
            )
            .unwrap();
        match revision {
            1 => rig
                .manager
                .store
                .deny_sql_table_read("ask_push_delivery", &DENIED),
            2 => rig
                .manager
                .store
                .deny_sql_table_read("ask_requests", &DENIED),
            4 => rig.vault.down.store(true, Ordering::SeqCst),
            5 => rig
                .manager
                .store
                .fail_ask_push_receipt_writes_for_test()
                .unwrap(),
            _ => (),
        }
        let key = crate::push_sender::ask_delivery_key(ASK_ID, revision, 1);
        for now in [1000, 2000] {
            rig.manager
                .push_ask_to_devices(
                    &ask,
                    PushKind::Delivery,
                    1000,
                    now,
                    Some(&key),
                    None,
                    None,
                    Some(
                        &prefrontal_core_store::presence_delivery::AskPresenceTarget::Revision(
                            revision,
                        ),
                    ),
                    None,
                )
                .await;
        }
    }
}

#[tokio::test]
async fn an_unacknowledged_phone_schedules_no_retry_then_receives_a_later_v2_push() {
    let rig = rig("push-unacknowledged-no-retry", &[("phone-a", "iPhone")]).await;
    let ask = record_ask(&rig);
    deliver(&rig, &ask, 1000).await;
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["seal_unavailable:sender_key_unacknowledged"]
    );
    assert_eq!(due_at(&rig, i64::MAX), 0);
    assert_eq!(rig.manager.redispatch_due_pushes(10_000_000).await, 0);
    assert_eq!(statuses(&rig, "phone-a").len(), 1);
    assert_eq!(rig.vault.reads.load(Ordering::SeqCst), 0);
    assert_eq!(rig.vault.seals.load(Ordering::SeqCst), 0);

    acknowledge(&rig, "phone-a").await;
    deliver(&rig, &ask, 10_000_001).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].sealed_payload[0], 2);
    assert_eq!(open_v2(&sent[0], MAC_SENDER_PK)["askId"], ASK_ID);
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

#[tokio::test]
async fn a_vault_outage_then_recovery_delivers_exactly_once_to_the_acknowledged_phone() {
    let rig = rig("push-redispatch-recovery", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    assert!(rig.transport.take().is_empty(), "nothing is sent in Base");
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["seal_unavailable:vault_unavailable"]
    );

    assert_eq!(rig.manager.redispatch_due_pushes(30_999).await, 0);
    rig.vault.down.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 1);
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(open_v2(&sent[0], MAC_SENDER_PK)["askId"], ASK_ID);

    assert_eq!(rig.manager.redispatch_due_pushes(10_000_000).await, 0);
    deliver(&rig, &ask, 10_000_000).await;
    assert!(
        rig.transport.take().is_empty(),
        "the phone already accepted it"
    );
}

#[tokio::test]
async fn retryable_seal_failure_calls_vault_once_and_leaves_push_due_for_redispatch() {
    let rig = rig("push-client-single-seal", &[("phone-a", "iPhone")]).await;
    let target = ClientVaultTarget::new(rig.vault.clone());
    rig.manager
        .push_auth()
        .replace_vault_for_test(target.sender_vault());
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);

    target.retryable_failure.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    assert_eq!(
        target.calls.load(Ordering::SeqCst),
        1,
        "seal must not retry in-call"
    );
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["seal_unavailable:vault_unavailable"]
    );
    assert!(rig.transport.take().is_empty(), "no Base fallback");
    assert_eq!(due_at(&rig, 30_999), 0);
    assert_eq!(due_at(&rig, 31_000), 1);
    assert_eq!(rig.manager.redispatch_due_pushes(30_999).await, 0);
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);

    target.retryable_failure.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 1);
    assert_eq!(target.calls.load(Ordering::SeqCst), 2);
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(open_v2(&sent[0], MAC_SENDER_PK)["askId"], ASK_ID);
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

#[tokio::test]
async fn malformed_published_seal_reply_keeps_vault_reply_invalid_receipt() {
    use base64::Engine as _;
    let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
    // Missing fields, short encapsulated keys, short tags, and malformed key
    // IDs are retryable vault reply failures, not payload errors.
    for reply in [
        json!({}),
        json!({"enc_b64": "AA==", "ciphertext_b64": "AA==", "key_id": MAC_SENDER_KEY_ID}),
        json!({"enc_b64": encode(&[0; 32]), "ciphertext_b64": "AA==", "key_id": MAC_SENDER_KEY_ID}),
        json!({"enc_b64": encode(&[0; 32]), "ciphertext_b64": encode(&[0; 16]), "key_id": "bad-key-id"}),
    ] {
        let rig = rig("push-client-malformed-seal", &[("phone-a", "iPhone")]).await;
        let target = ClientVaultTarget::new(rig.vault.clone());
        rig.manager
            .push_auth()
            .replace_vault_for_test(target.sender_vault());
        acknowledge(&rig, "phone-a").await;
        *target.seal_reply.lock().unwrap() = Some(reply);
        let ask = record_ask(&rig);
        deliver(&rig, &ask, 1000).await;
        assert_eq!(
            statuses(&rig, "phone-a").last().unwrap(),
            "seal_unavailable:vault_reply_invalid"
        );
        assert!(rig.transport.take().is_empty());
        assert_eq!(due_at(&rig, i64::MAX), 1);
        assert_eq!(target.calls.load(Ordering::SeqCst), 1);
    }
}

/// A roster that says whether it leaves a paired phone out.
struct ListedRoster {
    inner: Arc<Roster>,
    complete: std::sync::atomic::AtomicBool,
}

impl crate::callosum_consumer::PushTargetsLookup for ListedRoster {
    fn read(&self) -> crate::callosum_consumer::PushTargetsLookupFuture<'_> {
        crate::callosum_consumer::PushTargetsLookup::read(self.inner.as_ref())
    }

    fn read_listed(
        &self,
    ) -> PushFuture<'_, Result<(Vec<crate::callosum_consumer::PushTarget>, bool), String>> {
        let complete = self.complete.load(Ordering::SeqCst);
        Box::pin(async move { self.read().await.map(|targets| (targets, complete)) })
    }
}

#[tokio::test]
async fn only_a_complete_list_ends_the_retry_of_a_missing_phone() {
    let mut rig = rig("push-incomplete-list", &[("phone-a", "iPhone")]).await;
    let roster = Arc::new(ListedRoster {
        inner: rig.roster.clone(),
        complete: std::sync::atomic::AtomicBool::new(false),
    });
    rig.manager
        .configure_push_sender_transport_for_test(roster.clone(), rig.transport.clone());
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    let mut retryable = rig.transport.retryable.lock().unwrap();
    retryable.insert(target_of("phone-a"));
    drop(retryable);
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(due_at(&rig, 31_000), 1);

    rig.roster.0.lock().unwrap().clear();
    rig.manager.redispatch_due_pushes(31_000).await;
    assert_eq!(due_at(&rig, 60_999), 0, "the next look has to wait");
    assert_eq!(due_at(&rig, 61_000), 1, "the retry was given up");

    roster.complete.store(true, Ordering::SeqCst);
    rig.manager.redispatch_due_pushes(61_000).await;
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

/// A roster that can fail its read, the way an absent or timed-out Callosum does.
struct FlakyRoster {
    inner: Arc<Roster>,
    down: std::sync::atomic::AtomicBool,
}

impl crate::callosum_consumer::PushTargetsLookup for FlakyRoster {
    fn read(&self) -> crate::callosum_consumer::PushTargetsLookupFuture<'_> {
        if self.down.load(Ordering::SeqCst) {
            return Box::pin(async { Err("Callosum absent".to_owned()) });
        }
        crate::callosum_consumer::PushTargetsLookup::read(self.inner.as_ref())
    }
}

fn flaky_roster(rig: &mut Rig) -> Arc<FlakyRoster> {
    let roster = Arc::new(FlakyRoster {
        inner: rig.roster.clone(),
        down: std::sync::atomic::AtomicBool::new(false),
    });
    rig.manager
        .configure_push_sender_transport_for_test(roster.clone(), rig.transport.clone());
    roster
}

#[tokio::test]
async fn a_failed_roster_read_on_first_send_leaves_the_ask_to_the_first_send_sweep() {
    let mut rig = rig("push-roster-down-first", &[("phone-a", "iPhone")]).await;
    let roster = flaky_roster(&mut rig);
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    roster.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    assert!(rig.transport.take().is_empty());
    assert!(
        rig.manager
            .store
            .ask_push_receipts(ASK_ID)
            .unwrap()
            .is_empty(),
        "no phone was tried, so no receipt may end first-send recovery"
    );
    roster.down.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(61_001).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);
}

#[tokio::test]
async fn a_failed_roster_read_during_a_retry_keeps_the_phone_due() {
    let mut rig = rig("push-roster-down-retry", &[("phone-a", "iPhone")]).await;
    let roster = flaky_roster(&mut rig);
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    rig.vault.down.store(false, Ordering::SeqCst);
    roster.down.store(true, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        due_at(&rig, 31_000),
        1,
        "the retry survives the failed read"
    );
    roster.down.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

#[tokio::test]
async fn a_delivery_planned_before_its_ask_settled_is_not_sent() {
    use prefrontal_core::ask::store::AskStore;
    let rig = rig("push-settled-before-send", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    let result = json!({"request": rig.manager.store.ask_wire_projection(&ask).unwrap()});
    let plans = crate::push_sender::plan_ask_push_transitions(
        "ask.record",
        &Value::Null,
        &result,
        |id| rig.manager.store.get(id).unwrap(),
        |_, _| false,
    );
    AskStore::mark_pending_canceled_by_request_id(rig.manager.store.as_ref(), ASK_ID, 2000)
        .unwrap();
    rig.manager.push_ask_transition(&plans[0], 3000).await;
    assert!(
        rig.transport.take().is_empty(),
        "no banner for a settled ask"
    );
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

/// Accepts every push, and cancels the ask while its delivery is submitted.
struct SettlingTransport {
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    capture: Capture,
}

impl PushTransport for SettlingTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        if submission.kind == PushKind::Delivery {
            prefrontal_core::ask::store::AskStore::mark_pending_canceled_by_request_id(
                self.store.as_ref(),
                ASK_ID,
                2000,
            )
            .unwrap();
        }
        self.capture.0.lock().unwrap().push(submission);
        Box::pin(async { json!({"ok": true}) })
    }
}

#[tokio::test]
async fn a_delivery_accepted_after_its_ask_settled_is_resolved_at_once() {
    let mut rig = rig("push-settled-during-send", &[("phone-a", "iPhone")]).await;
    let transport = Arc::new(SettlingTransport {
        store: rig.manager.store.clone(),
        capture: Capture::default(),
    });
    rig.manager
        .configure_push_sender_transport_for_test(rig.roster.clone(), transport.clone());
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    deliver(&rig, &ask, 1000).await;
    let kinds: Vec<_> = transport
        .capture
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|submission| submission.kind)
        .collect();
    assert_eq!(kinds, [PushKind::Delivery, PushKind::AskResolved]);
}

/// A question with a default whose time is up at 61,001 ms, already shown on the phone.
async fn delivered_question_with_default(name: &str) -> Rig {
    let rig = rig(name, &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    // The pass reads the quiet hours of the project in which the asking head works.
    let store = &rig.manager.store;
    store
        .register_inbox_test_head("head-default", "opencode2", "ses_head")
        .unwrap();
    store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "head-default".into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode2".into(),
                native_session: "ses_head".into(),
                project_root: rig._dir.join("project").to_string_lossy().into_owned(),
                model: json!({"provider": "anthropic", "model": "test"}),
                plan: json!({"items": []}),
                plan_identity: "plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    let ask = record_ask_with_policy(
        &rig,
        "normal",
        false,
        json!({"mode": "veto_window", "waitUntil": 61_001, "effectiveAutonomy": 0.5}),
    );
    set_presence(&rig, cortexkit_presence::Where::Away);
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(rig.transport.take().len(), 1);
    rig
}

#[tokio::test]
async fn a_due_question_waits_for_the_registered_projects_settings() {
    use prefrontal_base::core_config::applied::fixtures::publish_project;
    let rig = delivered_question_with_default("push-default-missing-project-settings").await;
    let root = rig._dir.join("project");
    let settings = rig.manager.core_config_files();
    settings.bind_project(&root, &root.to_string_lossy());
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert!(rig.transport.take().is_empty());
    let ask = prefrontal_core::ask::store::AskStore::get(rig.manager.store.as_ref(), ASK_ID)
        .unwrap()
        .unwrap();
    assert_eq!(ask.auto_proceeded_at, None);

    publish_project(settings, &root, json!({}));
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert_eq!(
        rig.transport
            .take()
            .into_iter()
            .map(|sent| sent.kind)
            .collect::<Vec<_>>(),
        [PushKind::AskResolved]
    );
}

#[tokio::test]
async fn replaced_computer_never_applies_a_due_question_default() {
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};
    let rig = delivered_question_with_default("push-default-replaced-computer").await;
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "unknown");
    rig.manager
        .store
        .observe_computer_replacement(
            Replacement {
                id: "old-computer".into(),
                by: Some("Studio".into()),
                at_ms: 60_000,
                state: ReplacementState::Replaced,
            },
            60_000,
        )
        .unwrap();
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    let ask = prefrontal_core::ask::store::AskStore::get(rig.manager.store.as_ref(), ASK_ID)
        .unwrap()
        .unwrap();
    assert_eq!(ask.auto_proceeded_at, None);
    assert!(rig.transport.take().is_empty());
}

/// A mistake in a project's settings file must not keep its questions open for good.
#[tokio::test]
async fn a_due_question_goes_on_while_its_projects_settings_file_is_refused() {
    let rig = delivered_question_with_default("push-default-refused-project-settings").await;
    let root = rig._dir.join("project");
    let settings = rig.manager.core_config_files();
    let project = root.to_string_lossy().into_owned();
    settings.bind_project(&root, &project);
    let refusal = prefrontal_base::core_config::applied::SettingsRefusal {
        code: "invalid".into(),
        reason: "not JSON".into(),
        at_ms: 1,
    };
    settings.note_project_unavailable(&project, Some(refusal));
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    let kinds: Vec<_> = rig.transport.take().iter().map(|sent| sent.kind).collect();
    assert_eq!(kinds, [PushKind::AskResolved]);
}

#[tokio::test]
async fn a_question_that_went_on_by_its_default_sends_one_resolution() {
    let rig = delivered_question_with_default("push-default-taken").await;
    let store = &rig.manager.store;

    // Where the system doesn't say when the keyboard was used last, as on Linux and
    // Windows, Alfonso's report of a person at a computer keeps the question open.
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "unknown");
    set_presence(&rig, cortexkit_presence::Where::Computer);
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert!(rig.transport.take().is_empty());
    let waiting = prefrontal_core::ask::store::AskStore::get(store.as_ref(), ASK_ID);
    assert_eq!(waiting.unwrap().unwrap().auto_proceeded_at, None);

    set_presence(&rig, cortexkit_presence::Where::Away);
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    let sent = rig.transport.take();
    let kinds: Vec<_> = sent.iter().map(|submission| submission.kind).collect();
    assert_eq!(kinds, [PushKind::AskResolved]);
    assert_eq!(sent[0].collapse_id, ASK_ID);
}

/// After a start the question can be due before Alfonso's report of a person has been read.
#[tokio::test]
async fn a_default_due_at_the_start_waits_for_the_first_presence() {
    let rig = delivered_question_with_default("push-default-first-presence").await;
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "unknown");
    let holder = rig.manager.status_line_holder();
    holder.presence.disconnected();
    holder.presence.await_first_read();
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert!(rig.transport.take().is_empty());

    set_presence(&rig, cortexkit_presence::Where::Computer);
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert!(rig.transport.take().is_empty());

    set_presence(&rig, cortexkit_presence::Where::Away);
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    let kinds: Vec<_> = rig.transport.take().iter().map(|sent| sent.kind).collect();
    assert_eq!(kinds, [PushKind::AskResolved]);
}

/// Without Connected Devices no presence ever comes, so the question goes on after a minute.
#[tokio::test]
async fn a_default_due_at_the_start_waits_a_minute_at_most() {
    let rig = delivered_question_with_default("push-default-no-presence").await;
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "unknown");
    let holder = rig.manager.status_line_holder();
    holder.presence.disconnected();
    holder.presence.await_first_read();
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    assert!(rig.transport.take().is_empty());

    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    rig.manager.proceed_elapsed_user_asks(61_002).await;
    let kinds: Vec<_> = rig.transport.take().iter().map(|sent| sent.kind).collect();
    assert_eq!(kinds, [PushKind::AskResolved]);
}

/// A Linux desktop that never says that the person has left must not hold a question for good.
#[tokio::test]
async fn a_report_of_a_person_at_the_computer_holds_a_question_for_half_an_hour() {
    let rig = delivered_question_with_default("push-default-held").await;
    std::env::set_var("ALFONSO_CORE_TEST_IDLE_SECONDS", "unknown");
    set_presence(&rig, cortexkit_presence::Where::Computer);
    let end = 61_001 + 30 * 60_000;
    rig.manager.proceed_elapsed_user_asks(end - 1).await;
    assert!(rig.transport.take().is_empty());
    rig.manager.proceed_elapsed_user_asks(end).await;
    let kinds: Vec<_> = rig.transport.take().iter().map(|sent| sent.kind).collect();
    assert_eq!(kinds, [PushKind::AskResolved]);
}

#[tokio::test]
async fn a_desktop_routed_ask_is_rechecked_at_most_every_five_minutes() {
    let rig = rig("push-desktop-recheck", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    let presence = &rig.manager.status_line_holder().presence;
    let at = |location| cortexkit_presence::Summary {
        location,
        watching: vec![],
    };
    presence.set_get_for_test(at(cortexkit_presence::Where::Computer), i64::MAX);
    deliver(&rig, &ask, 1000).await;
    assert!(rig.transport.take().is_empty(), "routed to the desktop");
    let decided = || {
        rig.manager
            .store
            .presence_deliveries("ask", &[ASK_ID.to_owned()])
            .unwrap()[0]
            .decided_at_ms
    };
    assert_eq!(decided(), 1000);
    rig.manager.redispatch_due_pushes(61_001).await;
    assert_eq!(
        decided(),
        1000,
        "presence is not asked again within five minutes"
    );
    rig.manager.redispatch_due_pushes(301_000).await;
    assert_eq!(decided(), 301_000);
    assert!(rig.transport.take().is_empty());
    // The person walks away: the next check after five minutes reaches the phone.
    presence.set_get_for_test(at(cortexkit_presence::Where::Away), i64::MAX);
    rig.manager.redispatch_due_pushes(361_000).await;
    assert!(rig.transport.take().is_empty());
    rig.manager.redispatch_due_pushes(601_000).await;
    assert_eq!(rig.transport.take().len(), 1);
}

#[tokio::test]
async fn a_presence_held_retry_reaches_the_phone_at_the_next_recheck() {
    let rig = rig("push-retry-presence", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    set_presence(&rig, cortexkit_presence::Where::Away);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(due_at(&rig, 31_000), 1);

    rig.vault.down.store(false, Ordering::SeqCst);
    set_presence(&rig, cortexkit_presence::Where::Computer);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["seal_unavailable:vault_unavailable"],
        "holding a retry must not record a failed attempt"
    );

    set_presence(&rig, cortexkit_presence::Where::Away);
    assert_eq!(rig.manager.redispatch_due_pushes(330_999).await, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(rig.manager.redispatch_due_pushes(331_000).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["seal_unavailable:vault_unavailable", "200"]
    );
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

fn set_presence(rig: &Rig, location: cortexkit_presence::Where) {
    rig.manager.status_line_holder().presence.set_get_for_test(
        cortexkit_presence::Summary {
            location,
            watching: vec![],
        },
        i64::MAX,
    );
}

async fn plan_follow_up(rig: &Rig) -> crate::push_sender::PlannedAskPush {
    acknowledge(rig, "phone-a").await;
    let ask = record_ask(rig);
    set_presence(rig, cortexkit_presence::Where::Away);
    deliver(rig, &ask, 1_000).await;
    assert_eq!(rig.transport.take().len(), 1);
    reopen_form(rig)
}

fn reopen_form(rig: &Rig) -> crate::push_sender::PlannedAskPush {
    rig.manager
        .store
        .persist_form_answers_by_at_revision(
            ASK_ID,
            &json!({"route": "ship"}),
            2_000,
            None,
            Some(1),
        )
        .unwrap();
    let updated = rig
        .manager
        .store
        .follow_up_user_ask_form(
            ASK_ID,
            "ses_head",
            &json!([{"id":"route_two", "kind":"text", "title":"Second route", "recommended":""}]),
            Some(1),
            None,
            3_000,
        )
        .unwrap();
    let prefrontal_core_store::UpdateUserAskResult::Updated(reopened) = updated else {
        panic!("expected a follow-up round");
    };
    let result = json!({"status": "updated", "followUp": true,
        "request": rig.manager.store.ask_wire_projection(&reopened).unwrap()});
    let mut plans = crate::push_sender::plan_ask_push_transitions(
        "ask.update_user_ask",
        &Value::Null,
        &result,
        |id| rig.manager.store.get(id).unwrap(),
        |_, _| false,
    );
    assert_eq!(plans.len(), 1);
    let plan = plans.pop().unwrap();
    assert_eq!(
        plan.delivery_key.as_deref(),
        Some("ask_redispatch:revision:2:round:2")
    );
    plan
}

#[tokio::test]
async fn a_retry_that_sealed_before_a_follow_up_cannot_submit_the_old_round() {
    let rig = rig("push-ask-newer-round", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1_000).await;
    rig.vault.down.store(false, Ordering::SeqCst);
    assert_eq!(due_at(&rig, 31_000), 1);
    let sealed = rig.vault.seals.load(Ordering::SeqCst);
    let gate = rig.manager.push_gates.questions.lock().await;
    let reopen = async {
        while rig.vault.seals.load(Ordering::SeqCst) == sealed {
            tokio::task::yield_now().await;
        }
        let next = reopen_form(&rig);
        drop(gate);
        next
    };
    let (resent, next) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(rig.manager.redispatch_due_pushes(31_000), reopen)
    })
    .await
    .unwrap();
    assert_eq!(resent, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(due_at(&rig, 31_000), 0);
    rig.manager.push_ask_transition(&next, 31_000).await;
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(
        rig.manager
            .store
            .ask_accepted_push_devices_for_key(ASK_ID, next.delivery_key.as_deref().unwrap())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_presence_held_follow_up_round_reaches_the_phone_once() {
    let rig = rig("push-follow-up-presence", &[("phone-a", "iPhone")]).await;
    let plan = plan_follow_up(&rig).await;
    set_presence(&rig, cortexkit_presence::Where::Computer);
    rig.manager.push_ask_transition(&plan, 3_000).await;
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        statuses(&rig, "phone-a"),
        ["200"],
        "only round one reached the phone"
    );

    set_presence(&rig, cortexkit_presence::Where::Away);
    assert_eq!(rig.manager.redispatch_due_pushes(302_999).await, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(rig.manager.redispatch_due_pushes(303_000).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(statuses(&rig, "phone-a"), ["200", "200"]);
    assert_eq!(rig.manager.redispatch_due_pushes(603_000).await, 0);
    assert!(
        rig.transport.take().is_empty(),
        "the phone already has round two"
    );
}

#[tokio::test]
async fn a_follow_up_round_is_recovered_after_a_roster_outage() {
    let mut rig = rig("push-follow-up-roster", &[("phone-a", "iPhone")]).await;
    let roster = flaky_roster(&mut rig);
    let plan = plan_follow_up(&rig).await;
    roster.down.store(true, Ordering::SeqCst);
    rig.manager.push_ask_transition(&plan, 3_000).await;
    assert!(rig.transport.take().is_empty());
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);

    roster.down.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(63_001).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(statuses(&rig, "phone-a"), ["200", "200"]);
}

#[tokio::test]
async fn a_settled_ask_is_never_retried() {
    use prefrontal_core::ask::store::AskStore;
    let rig = rig("push-redispatch-settled", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    set_presence(&rig, cortexkit_presence::Where::Computer);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 0);
    assert_eq!(due_at(&rig, 331_000), 1);
    AskStore::mark_pending_canceled_by_request_id(rig.manager.store.as_ref(), ASK_ID, 32_000)
        .unwrap();
    rig.vault.down.store(false, Ordering::SeqCst);
    set_presence(&rig, cortexkit_presence::Where::Away);
    assert_eq!(rig.manager.redispatch_due_pushes(331_000).await, 0);
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        due_at(&rig, i64::MAX),
        0,
        "the retry is dropped once settled"
    );
}

#[tokio::test]
async fn a_retry_racing_an_ordinary_redispatch_sends_once() {
    let rig = rig("push-redispatch-race", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    rig.vault.down.store(false, Ordering::SeqCst);
    let (resent, ()) = tokio::join!(
        rig.manager.redispatch_due_pushes(31_000),
        deliver(&rig, &ask, 31_000),
    );
    assert!(resent <= 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

#[tokio::test]
async fn retries_back_off_over_consecutive_failures() {
    let rig = rig("push-redispatch-backoff", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    rig.vault.down.store(true, Ordering::SeqCst);
    deliver(&rig, &ask, 1000).await;
    // 30 s after the first failure, then 60 s, then 120 s.
    let mut failed_at = 1000;
    for wait in [30_000, 60_000, 120_000] {
        assert_eq!(
            due_at(&rig, failed_at + wait - 1),
            0,
            "not due before {wait} ms"
        );
        assert_eq!(due_at(&rig, failed_at + wait), 1, "due after {wait} ms");
        failed_at += wait;
        rig.manager.redispatch_due_pushes(failed_at).await;
    }
    assert_eq!(statuses(&rig, "phone-a").len(), 4);
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn phones_sharing_a_peer_name_keep_separate_receipts() {
    let rig = rig(
        "push-redispatch-shared-name",
        &[("phone-a", "iPhone"), ("phone-b", "iPhone")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    acknowledge(&rig, "phone-b").await;
    let ask = record_ask(&rig);
    rig.transport
        .refused
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    deliver(&rig, &ask, 1000).await;
    assert_eq!(rig.transport.take().len(), 2);
    rig.transport.refused.lock().unwrap().clear();
    // Phone B's failure is its own: the same-named phone A's acceptance does
    // not cover it.
    deliver(&rig, &ask, 2000).await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].target_x25519_pubkey_hex, target_of("phone-b"));
    assert_eq!(statuses(&rig, "phone-a"), ["200"]);
    assert_eq!(statuses(&rig, "phone-b").len(), 2);
}

fn notice(id: &str) -> crate::session_notice::Notice {
    crate::session_notice::Notice {
        round: 0,
        elicitation_id: id.into(),
        purpose: "escalated".into(),
        asker: Some(crate::session_notice::SessionRef {
            scope_ref: "scope-asker".into(),
            scope_epoch: 1,
        }),
        head: Some(crate::session_notice::SessionRef {
            scope_ref: "scope-head".into(),
            scope_epoch: 1,
        }),
        fields: json!({}),
    }
}

#[tokio::test]
async fn an_elicitation_accepted_on_phone_a_still_reaches_phone_b() {
    let rig = rig(
        "push-redispatch-elicitation",
        &[("phone-a", "iPhone"), ("phone-b", "iPad")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    acknowledge(&rig, "phone-b").await;
    let notice = notice("acc_redispatch");
    rig.transport
        .refused
        .lock()
        .unwrap()
        .insert(target_of("phone-b"));
    rig.manager
        .push_tool_permission_notice_to(&notice, None)
        .await;
    assert_eq!(rig.transport.take().len(), 2);
    rig.transport.refused.lock().unwrap().clear();
    rig.manager
        .push_tool_permission_notice_to(&notice, None)
        .await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].target_x25519_pubkey_hex, target_of("phone-b"));
}

#[tokio::test]
async fn a_card_rings_only_on_the_phones_that_it_names() {
    let rig = rig(
        "push-card-phones",
        &[("phone-a", "iPhone"), ("phone-b", "iPad")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    acknowledge(&rig, "phone-b").await;
    let card = |id: &str, devices: Value| {
        crate::session_notice::Notice::parse(json!({
            "elicitation_id":id, "purpose":"escalated",
            "fields":{"card_kind":"consent","subject":"Credential Vault","phone_only":true,
                "local_desktop":false,"devices":devices}
        }))
    };
    let named = card("el_named", json!(["phone-b", "phone-elsewhere"])).unwrap();
    rig.manager
        .push_tool_permission_notice_to(&named, None)
        .await;
    let sent = rig.transport.take();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].target_x25519_pubkey_hex, target_of("phone-b"));

    let nobody = card("el_nobody", json!([])).unwrap();
    rig.manager
        .push_tool_permission_notice_to(&nobody, None)
        .await;
    assert!(rig.transport.take().is_empty());
    assert!(card("el_wrong", json!("phone-b")).is_err());
}

#[tokio::test]
async fn reopened_elicitation_redispatch_uses_the_receipts_round() {
    for round_one_closed in [false, true] {
        let rig = rig("push-redispatch-reopened", &[("phone-a", "iPhone")]).await;
        acknowledge(&rig, "phone-a").await;
        rig.vault.down.store(true, Ordering::SeqCst);
        for round in [0, 1] {
            let notice = crate::session_notice::Notice::parse(json!({
                "elicitation_id":"el_retry_rounds", "purpose":"escalated", "round":round,
                "fields":{"card_kind":"config_plan","subject":"Grace in project CortexKit"}
            }))
            .unwrap();
            let body = serde_json::to_string(&notice).unwrap();
            rig.manager
                .store
                .record_tool_permission_notice(
                    "el_retry_rounds",
                    "escalated",
                    &body,
                    None,
                    None,
                    &[],
                    1,
                )
                .unwrap();
            rig.manager
                .push_tool_permission_notice_to(&notice, None)
                .await;
            if round == 0 || round_one_closed {
                let body = json!({"elicitation_id":"el_retry_rounds","purpose":"settled","round":round,"fields":{"outcome":"answered"}}).to_string();
                rig.manager
                    .store
                    .record_tool_permission_notice(
                        "el_retry_rounds",
                        "settled",
                        &body,
                        None,
                        None,
                        &[],
                        2,
                    )
                    .unwrap();
            }
        }
        assert!(rig.transport.take().is_empty());
        assert_eq!(due_at(&rig, i64::MAX), 2);
        rig.vault.down.store(false, Ordering::SeqCst);
        assert_eq!(
            rig.manager.redispatch_due_pushes(i64::MAX - 1).await,
            usize::from(!round_one_closed)
        );
        assert_eq!(rig.transport.take().len(), usize::from(!round_one_closed));
        let key = crate::session_notice::elicitation_push_key_in_round(
            "el_retry_rounds",
            PushKind::Delivery,
            1,
        );
        assert_eq!(
            rig.manager
                .store
                .ask_accepted_push_devices_for_key("el_retry_rounds", &key)
                .unwrap()
                .len(),
            usize::from(!round_one_closed)
        );
        assert_eq!(due_at(&rig, i64::MAX), 0);
    }
}

#[tokio::test]
async fn a_pending_elicitation_is_retried_until_it_settles() {
    let rig = rig(
        "push-redispatch-elicitation-retry",
        &[("phone-a", "iPhone")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    let id = "acc_retry";
    let body = serde_json::to_string(&notice(id)).unwrap();
    rig.manager
        .store
        .record_tool_permission_notice(id, "escalated", &body, None, None, &[], 1)
        .unwrap();
    rig.vault.down.store(true, Ordering::SeqCst);
    rig.manager
        .push_tool_permission_notice_to(&notice(id), None)
        .await;
    assert!(rig.transport.take().is_empty());
    let due = rig
        .manager
        .store
        .due_push_redispatches(i64::MAX, 10)
        .unwrap();
    assert_eq!(due.len(), 1);
    rig.vault.down.store(false, Ordering::SeqCst);
    assert_eq!(rig.manager.redispatch_due_pushes(i64::MAX - 1).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(due_at(&rig, i64::MAX), 0);
}

fn record_card(rig: &Rig, purpose: &str, round: u32, now: i64) -> crate::session_notice::Notice {
    let fields = match purpose {
        "settled" => json!({"outcome":"answered"}),
        _ => json!({"card_kind":"config_plan","subject":"Grace in project CortexKit"}),
    };
    let notice = crate::session_notice::Notice::parse(json!({
        "elicitation_id":"el_first_send", "purpose":purpose, "round":round, "fields":fields
    }))
    .unwrap();
    let body = serde_json::to_string(&notice).unwrap();
    rig.manager
        .store
        .record_tool_permission_notice("el_first_send", purpose, &body, None, None, &[], now)
        .unwrap();
    notice
}

#[tokio::test]
async fn a_card_whose_first_push_tried_no_phone_is_pushed_once_while_it_is_open() {
    for (round, closes) in [(0, false), (0, true), (1, false)] {
        let mut rig = rig("push-card-first-send", &[("phone-a", "iPhone")]).await;
        let roster = flaky_roster(&mut rig);
        acknowledge(&rig, "phone-a").await;
        if round == 1 {
            let first = record_card(&rig, "escalated", 0, crate::clock::now_ms());
            rig.manager
                .push_tool_permission_notice_to(&first, None)
                .await;
            assert_eq!(rig.transport.take().len(), 1);
            record_card(&rig, "settled", 0, crate::clock::now_ms());
        }
        let opened = record_card(&rig, "escalated", round, crate::clock::now_ms());
        roster.down.store(true, Ordering::SeqCst);
        rig.manager
            .push_tool_permission_notice_to(&opened, None)
            .await;
        let tried_at = crate::clock::now_ms();
        roster.down.store(false, Ordering::SeqCst);
        assert_eq!(rig.manager.redispatch_due_pushes(tried_at).await, 0);
        assert!(rig.transport.take().is_empty());
        if closes {
            record_card(&rig, "settled", round, tried_at);
        }

        let expected = usize::from(!closes);
        assert_eq!(
            rig.manager.redispatch_due_pushes(tried_at + 30_000).await,
            expected,
            "round {round}, closes: {closes}"
        );
        assert_eq!(rig.transport.take().len(), expected);
        // The receipt settles what was owed.
        let later = crate::clock::now_ms() + 3_600_000;
        assert_eq!(rig.manager.redispatch_due_pushes(later).await, 0);
        assert!(rig.transport.take().is_empty());
    }
}

#[tokio::test]
async fn a_retry_of_a_card_that_opens_again_meanwhile_sends_only_the_newer_round() {
    for has_receipt in [false, true] {
        let mut rig = rig("push-card-newer-round", &[("phone-a", "iPhone")]).await;
        let roster = flaky_roster(&mut rig);
        acknowledge(&rig, "phone-a").await;
        let first = record_card(&rig, "escalated", 0, crate::clock::now_ms());
        // A seal that fails leaves a receipt to retry, an unread roster leaves none.
        let outage = if has_receipt {
            &rig.vault.down
        } else {
            &roster.down
        };
        outage.store(true, Ordering::SeqCst);
        rig.manager
            .push_tool_permission_notice_to(&first, None)
            .await;
        outage.store(false, Ordering::SeqCst);

        let retry = crate::clock::now_ms() + 30_000;
        assert_eq!(due_at(&rig, retry), usize::from(has_receipt));
        let sealed = rig.vault.seals.load(Ordering::SeqCst);
        let gate = rig.manager.push_gates.cards.lock().await;
        let reopen = async {
            // The retry has its push sealed and waits for the lock.
            while rig.vault.seals.load(Ordering::SeqCst) == sealed {
                tokio::task::yield_now().await;
            }
            record_card(&rig, "escalated", 1, crate::clock::now_ms());
            drop(gate);
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(rig.manager.redispatch_due_pushes(retry), reopen)
        })
        .await
        .unwrap();
        assert!(rig.transport.take().is_empty(), "receipt: {has_receipt}");
        assert_eq!(due_at(&rig, i64::MAX), 0);

        let retry = crate::clock::now_ms() + 30_000;
        assert_eq!(rig.manager.redispatch_due_pushes(retry).await, 1);
        assert_eq!(rig.transport.take().len(), 1);
        let key = crate::session_notice::elicitation_push_key_in_round(
            "el_first_send",
            PushKind::Delivery,
            1,
        );
        assert_eq!(
            rig.manager
                .store
                .ask_accepted_push_devices_for_key("el_first_send", &key)
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn a_full_page_of_cards_for_a_phone_that_is_gone_does_not_hide_a_later_card() {
    let rig = rig("push-card-page", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let opened_at = crate::clock::now_ms() - 1_000;
    let mut conn = rusqlite::Connection::open(&rig.manager.core_ctx.sqlite_path).unwrap();
    let tx = conn.transaction().unwrap();
    for index in 0..64 {
        let id = format!("el_gone_{index}");
        let body = json!({
            "elicitation_id":id, "purpose":"escalated",
            "fields":{"card_kind":"rich_ui","subject":"Sales by region","phone_only":true,
                "device":"fed-phone:phone-gone"}
        });
        tx.execute(
            "INSERT INTO tool_permission_notice
             (elicitation_id,purpose,body_json,delivered,created_at) VALUES (?1,'escalated',?2,1,?3)",
            rusqlite::params![id, body.to_string(), opened_at],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO push_presence_delivery(kind,item_id,agent_id,deliver,decided_at_ms)
             VALUES ('card',?1,'','phone',?2)",
            rusqlite::params![id, opened_at],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    drop(conn);
    record_card(&rig, "escalated", 0, crate::clock::now_ms());
    rig.manager
        .store
        .record_presence_delivery(
            "card",
            "el_first_send",
            "",
            "phone",
            crate::clock::now_ms(),
            None,
        )
        .unwrap();

    for sent in [0, 1, 0] {
        let retry = crate::clock::now_ms() + 30_000;
        assert_eq!(rig.manager.redispatch_due_pushes(retry).await, sent);
        assert_eq!(rig.transport.take().len(), sent);
    }
    assert!(rig
        .manager
        .store
        .ask_push_receipts("el_gone_0")
        .unwrap()
        .is_empty());
}

const HOUR_MS: i64 = 3_600_000;

/// Approvals that names each card's state: `closed` ones are answered, the rest wait.
/// Like the real one, it doesn't answer about a tool permission, which another module filed.
struct CardStates {
    closed: &'static str,
}

#[async_trait::async_trait]
impl crate::consent_client::ConsentTransport for CardStates {
    async fn catalog(
        &self,
    ) -> Result<crate::consent_client::ConsentCatalog, subc_protocol::ErrorBody> {
        Ok(crate::consent_client::ConsentCatalog::from_modules(&[
            json!({"module_id":"cingulate","capabilities":{"provides":["consent/v1"]}}),
        ]))
    }

    async fn call(
        &self,
        _: &str,
        _: Option<&subc_protocol::scope::ScopeStamp>,
        body: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(body["method"], "consent.get");
        let id = &body["params"]["elicitation_id"];
        if id.as_str().unwrap().starts_with("acc_") {
            return Err(subc_protocol::ErrorBody::new(
                "elicitation_not_owner",
                "ask has no matching principal",
            ));
        }
        let state = if id == self.closed {
            "answered"
        } else {
            "pending"
        };
        Ok(json!({"result":{"elicitation_id":id,"state":state}}))
    }
}

/// Approvals gives up telling that a card closed after a day, so only Approvals
/// itself knows whether an older one still waits, and it tells only who filed the card.
#[tokio::test]
async fn card_retry_expires_while_waiting_for_the_send_gate() {
    let rig = rig("push-card-expires-under-gate", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let id = "el_expiring_retry";
    let now = crate::clock::now_ms();
    let expires = now + 1_000;
    let body = json!({"elicitation_id":id,"purpose":"escalated","round":0,
        "fields":{"card_kind":"config_plan","subject":"Grace","expires_at_ms":expires}});
    rig.manager
        .store
        .record_tool_permission_notice(id, "escalated", &body.to_string(), None, None, &[], now)
        .unwrap();
    let key = crate::session_notice::elicitation_push_key_in_round(id, PushKind::Delivery, 0);
    rig.manager
        .store
        .record_ask_push_delivery_with_key(
            &prefrontal_core_store::AskPushDelivery {
                ask_id: id.into(),
                device: "phone-a".into(),
                sent_at: now - 30_000,
                kind: "delivery".into(),
                apns_status: "seal_unavailable:vault_unavailable".into(),
                device_fingerprint: Some("phone-a".into()),
                device_name: None,
            },
            Some(&key),
        )
        .unwrap();
    assert_eq!(due_at(&rig, now), 1);
    let sealed = rig.vault.seals.load(Ordering::SeqCst);
    let gate = rig.manager.push_gates.cards.lock().await;
    let release = async {
        while rig.vault.seals.load(Ordering::SeqCst) == sealed {
            tokio::task::yield_now().await;
        }
        let remaining = expires.saturating_sub(crate::clock::now_ms()).max(0) as u64;
        tokio::time::sleep(std::time::Duration::from_millis(remaining + 1)).await;
        drop(gate);
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(rig.manager.redispatch_due_pushes(now), release)
    })
    .await
    .unwrap();
    assert!(rig.transport.take().is_empty());
    assert_eq!(due_at(&rig, now), 0);
}

#[tokio::test]
async fn only_a_card_that_still_waits_gets_a_late_first_alert() {
    let mut rig = rig("push-card-late", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let now = crate::clock::now_ms();
    let record = |id: &str, age: i64, expires_at: Option<i64>| {
        let mut fields = json!({"card_kind":"config_plan","subject":"Grace in project CortexKit"});
        if let Some(at) = expires_at {
            fields["expires_at_ms"] = json!(at);
        }
        let body = json!({"elicitation_id":id,"purpose":"escalated","round":0,"fields":fields});
        rig.manager
            .store
            .record_tool_permission_notice(
                id,
                "escalated",
                &body.to_string(),
                None,
                None,
                &[],
                now - age,
            )
            .unwrap();
    };
    record("acc_late_foreign", 27 * HOUR_MS, None);
    record("el_late_closed", 26 * HOUR_MS, None);
    record("el_late_open", 25 * HOUR_MS, None);
    record("el_late_expired", HOUR_MS, Some(now - 1));

    // Without Approvals nobody confirms the old ones.
    assert_eq!(rig.manager.redispatch_due_pushes(now + 30_000).await, 0);
    assert!(rig.transport.take().is_empty());

    rig.manager.set_consent_transport(Arc::new(CardStates {
        closed: "el_late_closed",
    }));
    assert_eq!(rig.manager.redispatch_due_pushes(now + 30_000).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    let receipts = |id: &str| rig.manager.store.ask_push_receipts(id).unwrap().len();
    assert_eq!(
        [
            "acc_late_foreign",
            "el_late_closed",
            "el_late_open",
            "el_late_expired"
        ]
        .map(receipts),
        [0, 0, 1, 0]
    );
}

#[tokio::test]
async fn a_card_that_told_nobody_is_pushed_once_after_a_start_even_a_day_later() {
    let name = "push-card-stopped";
    for (age, decided) in [(0, false), (25 * HOUR_MS, false), (25 * HOUR_MS, true)] {
        let mut rig = rig(name, &[("phone-a", "iPhone")]).await;
        acknowledge(&rig, "phone-a").await;
        let opened = record_card(&rig, "escalated", 0, crate::clock::now_ms() - age);
        if decided {
            let roster = flaky_roster(&mut rig);
            roster.down.store(true, Ordering::SeqCst);
            rig.manager
                .push_tool_permission_notice_to(&opened, None)
                .await;
        }

        let mut rig = rig.restart(name);
        rig.manager
            .set_consent_transport(Arc::new(CardStates { closed: "" }));
        let started_at = crate::clock::now_ms();
        if age == 0 {
            assert_eq!(rig.manager.redispatch_due_pushes(started_at).await, 0);
        }
        assert!(rig.transport.take().is_empty());
        let retry = started_at + 30_000;
        assert_eq!(
            rig.manager.redispatch_due_pushes(retry).await,
            1,
            "age {age}, decided: {decided}"
        );
        assert_eq!(rig.transport.take().len(), 1);
        for later in [retry, crate::clock::now_ms() + HOUR_MS] {
            assert_eq!(rig.manager.redispatch_due_pushes(later).await, 0);
            assert!(rig.transport.take().is_empty());
        }
    }
}

#[tokio::test]
async fn a_card_that_opens_again_owes_its_own_first_alert() {
    let name = "push-card-reopened";
    let rig = rig(name, &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let opened_at = crate::clock::now_ms() - 25 * HOUR_MS;
    record_card(&rig, "escalated", 0, opened_at);
    rig.manager
        .store
        .record_presence_delivery("card", "el_first_send", "", "desktop", opened_at, None)
        .unwrap();
    record_card(&rig, "settled", 0, opened_at);
    // Prefrontal stops before it decides where round one is announced.
    record_card(&rig, "escalated", 1, opened_at);

    let mut rig = rig.restart(name);
    rig.manager
        .set_consent_transport(Arc::new(CardStates { closed: "" }));
    for sent in [1, 0] {
        let retry = crate::clock::now_ms() + 30_000;
        assert_eq!(rig.manager.redispatch_due_pushes(retry).await, sent);
        assert_eq!(rig.transport.take().len(), sent);
    }
    let key = crate::session_notice::elicitation_push_key_in_round(
        "el_first_send",
        PushKind::Delivery,
        1,
    );
    assert_eq!(
        rig.manager
            .store
            .ask_accepted_push_devices_for_key("el_first_send", &key)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_card_the_computer_announced_a_day_ago_does_not_ring_on_the_phone() {
    let rig = rig("push-card-announced", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let id = "acc_announced";
    let body = serde_json::to_string(&notice(id)).unwrap();
    let opened_at = crate::clock::now_ms() - 25 * HOUR_MS;
    rig.manager
        .store
        .record_tool_permission_notice(id, "escalated", &body, None, None, &[], opened_at)
        .unwrap();
    set_presence(&rig, cortexkit_presence::Where::Computer);
    rig.manager
        .push_tool_permission_notice_to(&notice(id), None)
        .await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    let recheck = crate::clock::now_ms() + OFF_PHONE_RECHECK_MS;
    assert_eq!(rig.manager.redispatch_due_pushes(recheck).await, 0);
    assert!(rig.transport.take().is_empty());
}

#[tokio::test]
async fn a_card_that_leaves_the_computer_during_a_roster_outage_still_reaches_the_phone_once() {
    let mut rig = rig("push-card-promoted", &[("phone-a", "iPhone")]).await;
    let roster = flaky_roster(&mut rig);
    acknowledge(&rig, "phone-a").await;
    let id = "acc_promoted";
    let body = serde_json::to_string(&notice(id)).unwrap();
    rig.manager
        .store
        .record_tool_permission_notice(
            id,
            "escalated",
            &body,
            None,
            None,
            &[],
            crate::clock::now_ms(),
        )
        .unwrap();
    set_presence(&rig, cortexkit_presence::Where::Computer);
    rig.manager
        .push_tool_permission_notice_to(&notice(id), None)
        .await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    roster.down.store(true, Ordering::SeqCst);
    let recheck = crate::clock::now_ms() + OFF_PHONE_RECHECK_MS;
    assert_eq!(rig.manager.redispatch_due_pushes(recheck).await, 0);
    assert_eq!(
        rig.manager
            .store
            .presence_deliveries("card", &[id.to_owned()])
            .unwrap()[0]
            .deliver,
        "phone"
    );
    roster.down.store(false, Ordering::SeqCst);
    let retry = crate::clock::now_ms() + 30_000;
    assert_eq!(rig.manager.redispatch_due_pushes(retry).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(rig.manager.redispatch_due_pushes(retry).await, 0);
    assert!(rig.transport.take().is_empty());
}

/// Recovers a failed device lookup while desktop presence holds its first retry.
async fn lookup_failure_then_desktop(name: &str) -> Rig {
    let rig = rig(name, &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    let ask = record_ask(&rig);
    set_presence(&rig, cortexkit_presence::Where::Away);
    fail_lookup(&rig, "phone-a");
    deliver(&rig, &ask, 1_000).await;
    assert_eq!(statuses(&rig, "phone-a"), [LOOKUP_ERROR]);
    assert_eq!(due_at(&rig, 31_000), 1);
    // The device lookup recovers, but the person is at the computer.
    *rig.roster.0.lock().unwrap() = vec![lab_phone("phone-a", "iPhone", 1)];
    set_presence(&rig, cortexkit_presence::Where::Computer);
    assert_eq!(rig.manager.redispatch_due_pushes(31_000).await, 0);
    assert!(rig.transport.take().is_empty());
    rig
}

fn ask_deliveries(rig: &Rig) -> usize {
    rig.transport
        .take()
        .into_iter()
        .filter(|submission| submission.kind == PushKind::Delivery)
        .count()
}

#[tokio::test]
async fn lookup_retry_held_briefly_reaches_the_phone() {
    let rig = lookup_failure_then_desktop("lookup-presence-brief").await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    rig.manager.redispatch_due_pushes(331_000).await;
    assert_eq!(ask_deliveries(&rig), 1);
}

#[tokio::test]
async fn replacing_card_redispatch_follows_ring_rule_at_retry_time() {
    let rig = rig(
        "push-redispatch-replacing-card",
        &[("phone-a", "iPhone"), ("phone-b", "iPhone")],
    )
    .await;
    acknowledge(&rig, "phone-a").await;
    acknowledge(&rig, "phone-b").await;

    let card_notice = |id: &str, replaces: Option<Value>| {
        let mut fields =
            json!({"card_kind": "config_plan", "subject": "Grace in project CortexKit"});
        if let Some(replaces) = replaces {
            fields["replaces"] = replaces;
        }
        crate::session_notice::Notice::parse(json!({
            "elicitation_id": id, "purpose": "escalated", "fields": fields,
        }))
        .unwrap()
    };
    let record_open = |notice: &crate::session_notice::Notice| {
        let body = serde_json::to_string(notice).unwrap();
        rig.manager
            .store
            .record_tool_permission_notice(
                &notice.elicitation_id,
                "escalated",
                &body,
                None,
                None,
                &[],
                1,
            )
            .unwrap();
    };
    let phone_a_only = HashSet::from(["phone-a".to_owned()]);
    let phone_b_only = HashSet::from(["phone-b".to_owned()]);

    // Card 1 rings on both phones.
    let first = card_notice("el_chain_1", None);
    record_open(&first);
    rig.manager
        .push_tool_permission_notice_to(&first, None)
        .await;
    assert_eq!(rig.transport.take().len(), 2);

    // Replacing card 2: phone B's send fails sealing (a retryable failure
    // without in-memory route backoff). Phone A gets a quiet banner; both
    // phones rang for card 1 moments ago.
    let second = card_notice("el_chain_2", Some(json!(["el_chain_1"])));
    record_open(&second);
    rig.vault.down.store(true, Ordering::SeqCst);
    rig.manager
        .push_tool_permission_notice_to(&second, Some(&phone_b_only))
        .await;
    rig.vault.down.store(false, Ordering::SeqCst);
    assert!(rig.transport.take().is_empty());
    assert_eq!(
        due_at(&rig, i64::MAX),
        1,
        "phone B's failed push is due for retry"
    );
    rig.manager
        .push_tool_permission_notice_to(&second, Some(&phone_a_only))
        .await;
    let sent_to_a = rig.transport.take();
    assert_eq!(sent_to_a.len(), 1);
    assert_eq!(sent_to_a[0].target_x25519_pubkey_hex, target_of("phone-a"));
    assert_eq!(open_v2(&sent_to_a[0], MAC_SENDER_PK)["quiet"], json!(true));

    // First retry of phone B runs less than an hour after its ring on card 1:
    // phone B gets the banner with quiet: true, and phone A is not resent.
    assert_eq!(rig.manager.redispatch_due_pushes(i64::MAX - 1).await, 1);
    let resent = rig.transport.take();
    assert_eq!(resent.len(), 1);
    assert_eq!(resent[0].target_x25519_pubkey_hex, target_of("phone-b"));
    let resent_text = open_v2(&resent[0], MAC_SENDER_PK);
    assert_eq!(resent_text["quiet"], json!(true));
    assert_eq!(resent_text["cardKind"], "config_plan");
    assert_eq!(resent[0].kind, PushKind::Delivery);
    assert_eq!(resent[0].interruption_level, "active");
    assert_eq!(resent[0].collapse_id, sent_to_a[0].collapse_id);
    assert_eq!(due_at(&rig, i64::MAX), 0, "phone B accepted the retry");

    // A third card in the chain fails for phone B again, but by the time the
    // retry runs phone B's chain rings are over an hour old, so it rings.
    let third = card_notice("el_chain_3", Some(json!(["el_chain_2", "el_chain_1"])));
    record_open(&third);
    rig.vault.down.store(true, Ordering::SeqCst);
    rig.manager
        .push_tool_permission_notice_to(&third, Some(&phone_b_only))
        .await;
    rig.vault.down.store(false, Ordering::SeqCst);
    assert!(rig.transport.take().is_empty());
    assert_eq!(due_at(&rig, i64::MAX), 1);

    let old = crate::clock::now_ms() - 61 * 60_000;
    rusqlite::Connection::open(&rig.manager.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE ask_push_delivery SET sent_at=?1 + rowid WHERE ask_id IN ('el_chain_1', 'el_chain_2') AND device_fingerprint='phone-b'",
            [old],
        )
        .unwrap();

    assert_eq!(rig.manager.redispatch_due_pushes(i64::MAX - 1).await, 1);
    let resent = rig.transport.take();
    assert_eq!(resent.len(), 1);
    assert_eq!(resent[0].target_x25519_pubkey_hex, target_of("phone-b"));
    let resent_text = open_v2(&resent[0], MAC_SENDER_PK);
    assert!(resent_text.get("quiet").is_none(), "{resent_text}");
    assert_eq!(resent_text["cardKind"], "config_plan");
}

#[tokio::test]
async fn lookup_retry_held_past_its_expiry_still_reaches_the_phone() {
    let rig = lookup_failure_then_desktop("lookup-presence-expired").await;
    // The last desktop check runs late, and after the original 901_000 expiry.
    for now in [331_000, 631_000, 938_000] {
        assert_eq!(rig.manager.redispatch_due_pushes(now).await, 0);
    }
    assert_eq!(ask_deliveries(&rig), 0);
    set_presence(&rig, cortexkit_presence::Where::Away);
    assert_eq!(rig.manager.redispatch_due_pushes(1_237_999).await, 0);
    assert_eq!(ask_deliveries(&rig), 0);
    // The first check after the retry is due can also land late.
    assert_eq!(rig.manager.redispatch_due_pushes(1_245_000).await, 1);
    assert_eq!(ask_deliveries(&rig), 1);
}

/// A roster whose every read panics.
#[derive(Default)]
struct PanickingRoster(std::sync::atomic::AtomicUsize);

impl crate::callosum_consumer::PushTargetsLookup for PanickingRoster {
    fn read(&self) -> crate::callosum_consumer::PushTargetsLookupFuture<'_> {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("the paired phones can't be read");
    }
}

#[tokio::test]
async fn a_pass_that_panics_lets_the_next_one_run() {
    let mut rig = rig("push-redispatch-panic", &[]).await;
    let roster = Arc::new(PanickingRoster::default());
    rig.manager
        .configure_push_sender_transport_for_test(roster.clone(), rig.transport.clone());
    let manager = Arc::new(rig.manager.clone());
    for pass in 1..=2 {
        manager.spawn_push_redispatch(crate::clock::now_ms());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while manager.push_redispatch_in_flight.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a pass that panicked still counts as running");
        assert_eq!(roster.0.load(Ordering::SeqCst), pass);
    }
}

/// Approvals with `consent.open_cards`: answers from `open` for the requested
/// ids only, and fails the `consent.open_cards` call with a given ordinal.
struct OpenCards {
    declared: bool,
    open: std::sync::Mutex<Vec<Value>>,
    fail_on_call: std::sync::Mutex<Option<usize>>,
    calls: std::sync::Mutex<Vec<Value>>,
    observe_pushes: Option<Arc<crate::test_runtime::push_redispatch::Transport>>,
}

#[async_trait::async_trait]
impl crate::consent_client::ConsentTransport for OpenCards {
    async fn catalog(
        &self,
    ) -> Result<crate::consent_client::ConsentCatalog, subc_protocol::ErrorBody> {
        let mut provides = vec!["consent/v1"];
        if self.declared {
            provides.push(crate::consent_client::CAP_CONSENT_OPEN_CARDS_V1);
        }
        Ok(crate::consent_client::ConsentCatalog::from_modules(&[
            json!({"module_id":"cingulate","capabilities":{"provides":provides}}),
        ]))
    }

    async fn call(
        &self,
        _: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        body: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        assert!(
            scope.is_none(),
            "open_cards goes over a route without a session"
        );
        assert_eq!(body["method"], "consent.open_cards");
        let params = &body["params"];
        let raw_ids = params["ids"].as_array().unwrap();
        let ids: HashSet<&str> = raw_ids.iter().map(|id| id.as_str().unwrap()).collect();
        assert_eq!(ids.len(), raw_ids.len(), "ids in one call are distinct");
        assert!((1..=64).contains(&ids.len()), "1 to 64 ids per call");
        let ordinal = {
            let mut calls = self.calls.lock().unwrap();
            calls.push(params.clone());
            calls.len()
        };
        if let Some(transport) = &self.observe_pushes {
            if ordinal <= 2 {
                assert_eq!(transport.capture.0.lock().unwrap().len(), ordinal);
            }
        }
        if *self.fail_on_call.lock().unwrap() == Some(ordinal) {
            return Err(subc_protocol::ErrorBody::new(
                "open_cards_unavailable",
                "Approvals can't list open cards right now",
            ));
        }
        let open: Vec<Value> = self
            .open
            .lock()
            .unwrap()
            .iter()
            .filter(|card| card["id"].as_str().is_some_and(|id| ids.contains(id)))
            .cloned()
            .collect();
        Ok(json!({"result":{"open":open}}))
    }
}

/// Seeds `count` old cards in one transaction: 64 with a phone decision and the
/// rest without one, so one pass's two card searches return all of them together.
fn record_old_cards(rig: &Rig, prefix: &str, count: usize, opened_at: i64) -> Vec<String> {
    assert!(count > 64);
    let mut conn = rusqlite::Connection::open(&rig.manager.core_ctx.sqlite_path).unwrap();
    let tx = conn.transaction().unwrap();
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        let id = if index % 2 == 0 {
            format!("el_{prefix}_{index:03}")
        } else {
            format!("acc_{prefix}_{index:03}")
        };
        let round = if index == 4 { 3 } else { 0 };
        let body = if id.starts_with("el_") {
            json!({
                "elicitation_id": id, "purpose": "escalated", "round": round,
                "fields": {"card_kind":"config_plan","subject":"Old card"}
            })
        } else {
            json!({
                "elicitation_id": id, "purpose": "escalated", "round": round,
                "asker": {"scope_ref":"scope-asker","scope_epoch":1},
                "head": {"scope_ref":"scope-head","scope_epoch":1},
                "fields": {}
            })
        };
        let notice = crate::session_notice::Notice::parse(body).unwrap();
        tx.execute(
            "INSERT INTO tool_permission_notice
             (elicitation_id,purpose,body_json,delivered,created_at,round)
             VALUES (?1,'escalated',?2,1,?3,?4)",
            rusqlite::params![
                id,
                serde_json::to_string(&notice).unwrap(),
                opened_at,
                round
            ],
        )
        .unwrap();
        if index < 64 {
            tx.execute(
                "INSERT INTO push_presence_delivery(kind,item_id,agent_id,deliver,decided_at_ms)
                 VALUES ('card',?1,'','phone',?2)",
                rusqlite::params![id, opened_at],
            )
            .unwrap();
        }
        ids.push(id);
    }
    tx.commit().unwrap();
    ids
}

#[tokio::test]
async fn open_cards_capability_asks_once_per_64_and_rings_only_open_cards() {
    let mut rig = rig("push-open-cards-batches", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    let now = crate::clock::now_ms();
    let ids = record_old_cards(&rig, "batch", 70, now - 25 * HOUR_MS);

    let should_ring = |index: usize| index % 2 == 0 || matches!(index, 7 | 9);
    let mut open = Vec::new();
    for index in 0..70 {
        if index == 1 {
            // Approvals has a newer round open than this notice's round, so this
            // old notice doesn't ring.
            open.push(json!({"id": ids[index], "round": 2}));
        } else if should_ring(index) {
            if index == 4 {
                open.push(json!({"id": ids[index], "round": 3, "expires_at_ms": now + HOUR_MS}));
            } else {
                // A missing `round` means 0, as in the opening notice.
                open.push(json!({"id": ids[index]}));
            }
        }
    }
    let transport = Arc::new(OpenCards {
        declared: true,
        open: std::sync::Mutex::new(open),
        fail_on_call: std::sync::Mutex::new(None),
        calls: std::sync::Mutex::new(Vec::new()),
        observe_pushes: None,
    });
    rig.manager.set_consent_transport(transport.clone());

    assert_eq!(rig.manager.redispatch_due_pushes(now + 60_000).await, 37);
    assert_eq!(rig.transport.take().len(), 37);
    for (index, id) in ids.iter().enumerate() {
        let receipts = rig.manager.store.ask_push_receipts(id).unwrap().len();
        assert_eq!(
            receipts,
            usize::from(should_ring(index)),
            "card {id} (index {index})"
        );
    }

    {
        let calls = transport.calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            2,
            "70 old cards take two consent.open_cards calls"
        );
        assert_eq!(calls[0]["ids"].as_array().unwrap().len(), 64);
        assert_eq!(calls[1]["ids"].as_array().unwrap().len(), 6);
        let mut asked: Vec<&str> = calls
            .iter()
            .flat_map(|params| params["ids"].as_array().unwrap().iter())
            .map(|id| id.as_str().unwrap())
            .collect();
        asked.sort_unstable();
        let mut expected: Vec<&str> = ids.iter().map(String::as_str).collect();
        expected.sort_unstable();
        assert_eq!(asked, expected);
    }

    // Cards that were absent from `open` are remembered closed for their round:
    // after a restart with fresh search cursors, even though Approvals now lists
    // them as open, they are never asked for and never ring.
    let mut rig = rig.restart("push-open-cards-batches");
    rig.manager.set_consent_transport(transport.clone());
    set_presence(&rig, cortexkit_presence::Where::Away);
    let mut open_again = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        let round = if index == 4 {
            3
        } else if index == 1 {
            2
        } else {
            0
        };
        open_again.push(json!({"id":id,"round":round}));
    }
    *transport.open.lock().unwrap() = open_again;
    transport.calls.lock().unwrap().clear();

    assert_eq!(rig.manager.redispatch_due_pushes(now + 90_000).await, 0);
    assert!(rig.transport.take().is_empty());
    {
        let calls = transport.calls.lock().unwrap();
        let asked: Vec<&str> = calls
            .iter()
            .flat_map(|params| params["ids"].as_array().unwrap().iter())
            .map(|id| id.as_str().unwrap())
            .collect();
        for index in 0..70 {
            if !should_ring(index) && index != 1 {
                assert!(
                    !asked.contains(&ids[index].as_str()),
                    "{} was remembered closed yet asked again",
                    ids[index]
                );
            }
        }
    }
}

#[tokio::test]
async fn a_failed_open_cards_batch_leaves_only_its_cards_due() {
    let mut rig = rig("push-open-cards-failed", &[("phone-a", "iPhone")]).await;
    acknowledge(&rig, "phone-a").await;
    set_presence(&rig, cortexkit_presence::Where::Away);
    let now = crate::clock::now_ms();
    let ids = record_old_cards(&rig, "fail", 65, now - 25 * HOUR_MS);
    let fresh = record_card(&rig, "escalated", 0, now);

    let open = vec![json!({"id":ids[1]}), json!({"id":ids[64]})];
    let transport = Arc::new(OpenCards {
        declared: true,
        open: std::sync::Mutex::new(open),
        fail_on_call: std::sync::Mutex::new(Some(2)),
        calls: std::sync::Mutex::new(Vec::new()),
        observe_pushes: Some(rig.transport.clone()),
    });
    rig.manager.set_consent_transport(transport.clone());

    let receipts = |id: &str| rig.manager.store.ask_push_receipts(id).unwrap().len();
    assert_eq!(rig.manager.redispatch_due_pushes(now + 60_000).await, 2);
    assert_eq!(rig.transport.take().len(), 2);
    assert_eq!(transport.calls.lock().unwrap().len(), 2);
    assert_eq!(receipts(&fresh.elicitation_id), 1);
    assert_eq!(receipts(&ids[1]), 1);
    assert_eq!(receipts(&ids[64]), 0);

    // The successful batch's omissions were remembered; the failed batch's card
    // is still due and rings when Approvals answers the next pass.
    *transport.fail_on_call.lock().unwrap() = None;
    *transport.open.lock().unwrap() = ids.iter().map(|id| json!({"id":id})).collect();
    assert_eq!(rig.manager.redispatch_due_pushes(now + 90_000).await, 1);
    assert_eq!(rig.transport.take().len(), 1);
    assert_eq!(receipts(&ids[64]), 1);
    let calls = transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2]["ids"], json!([ids[64]]));
}
