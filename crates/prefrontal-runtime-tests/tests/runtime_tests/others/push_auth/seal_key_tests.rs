//! The sealing key a phone names itself, and the samples of both sender key
//! operations with it.

use super::*;
use crate::callosum_consumer::decode_targets_reply;
use prefrontal_core_store::PushPhoneAck;

const PHONE: &str = "425ed4e4a36b30ea21b90e21c712c649";
/// The key an untruthful push service answers with. Its private half is known
/// here, so the tests can show that the service couldn't open the push.
const SERVICE_PK: &str = SECOND_SENDER_PK;
const SERVICE_SK: &str = SECOND_SENDER_SK;

/// The phone as Callosum's reply describes it. `service_key` is the member the
/// push service answers with; `None` leaves it out.
fn answered_phone(fingerprint: &str, service_key: Option<Value>) -> PushTarget {
    let mut push = json!({
        "state": "ready",
        "routes": [
            {"environment": "production", "platform_token": "token-a"},
            {"environment": "sandbox", "platform_token": "token-b"},
        ],
    });
    if let Some(key) = service_key {
        push["push_seal_pubkey"] = key;
    }
    decode_targets_reply(Ok(json!({"targets": [{
        "fingerprint": fingerprint,
        "name": "iPhone",
        "target_x25519_pubkey_hex": "31".repeat(32),
        "push": push,
    }]})))
    .unwrap()
    .remove(0)
}

async fn name_key(auth: &PushAuth, phone: &str, seal_key: &str) {
    auth.serve_phone_op(
        OP_SENDER_KEY_ACK,
        &json!({"keyIds": [MAC_SENDER_KEY_ID], "sealKey": seal_key}),
        Some(phone),
        10,
    )
    .await
    .unwrap();
}

fn opens_with(submission: &PushSubmission, private_key: &str) -> bool {
    cortexkit_push_seal::open_auth(
        &bytes(private_key),
        &bytes(MAC_SENDER_PK),
        &submission.sealed_payload,
    )
    .is_ok()
}

/// Everything this phone is sent now: one alert on both routes through the
/// shared path, then one "Verify it's you" alert.
async fn send_both_ways(auth: &Arc<PushAuth>, phone: PushTarget) -> Vec<PushSubmission> {
    let fingerprint = phone.fingerprint.clone();
    let (sender, capture) = sender(auth, vec![phone]);
    let results = sender
        .send_ask(&ask("ask_seal_key"), PushKind::Delivery, 1000, 1000)
        .await;
    assert!(
        results.iter().all(|result| result.apns_status == "200"),
        "{results:?}"
    );
    let mut submissions = capture.0.lock().unwrap().clone();
    assert_eq!(submissions.len(), 2);
    let confirmation = sender
        .prepare_confirmation(
            &fingerprint,
            PushKind::ConfirmationRetraction,
            "confirmation",
            b"{}",
        )
        .await;
    submissions.push(confirmation.ok().expect("the confirmation is sealed"));
    submissions
}

#[tokio::test]
async fn a_phone_that_named_its_key_is_sealed_to_it_whatever_the_service_answers() {
    let (_dir, _store, _vault, auth) = auth("push-auth-named-key");
    name_key(&auth, PHONE, PHONE_PK).await;
    for service_key in [
        Some(json!(SERVICE_PK)),
        Some(json!(PHONE_PK)),
        Some(json!("not a key")),
        Some(json!("")),
        Some(Value::Null),
        None,
    ] {
        let submissions = send_both_ways(&auth, answered_phone(PHONE, service_key.clone())).await;
        for submission in &submissions {
            assert!(opens_with(submission, PHONE_SK), "{service_key:?}");
            assert!(!opens_with(submission, SERVICE_SK), "{service_key:?}");
        }
    }
}

#[tokio::test]
async fn an_acknowledgement_without_a_key_returns_to_the_services() {
    let (_dir, store, _vault, auth) = auth("push-auth-key-withdrawn");
    let phone = || answered_phone(PHONE, Some(json!(SERVICE_PK)));
    name_key(&auth, PHONE, PHONE_PK).await;
    assert!(opens_with(
        &send_both_ways(&auth, phone()).await[0],
        PHONE_SK
    ));

    acknowledge(&auth, PHONE, &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    assert_eq!(store.push_phone_ack(PHONE).unwrap().seal_key, None);
    for submission in send_both_ways(&auth, phone()).await {
        assert!(opens_with(&submission, SERVICE_SK));
    }
}

/// Without a key from the phone, a service that names none can't be sealed for,
/// and the receipt says so as it did before phones could name a key.
#[tokio::test]
async fn a_phone_without_any_key_gets_nothing() {
    let (_dir, _store, vault, auth) = auth("push-auth-no-key");
    acknowledge(&auth, PHONE, &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    let (sender, capture) = sender(&auth, vec![answered_phone(PHONE, None)]);
    let results = sender
        .send_ask(&ask("ask_no_key"), PushKind::Delivery, 1000, 1000)
        .await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].device, PHONE);
    assert!(
        results[0]
            .apns_status
            .starts_with("invalid callosum push-device reply: missing field"),
        "{results:?}"
    );
    assert!(matches!(
        sender
            .prepare_confirmation(
                PHONE,
                PushKind::ConfirmationRetraction,
                "confirmation",
                b"{}"
            )
            .await,
        Err(crate::push_sender::ConfirmationPreparationError::NotSent)
    ));
    assert!(capture.0.lock().unwrap().is_empty());
    assert_eq!(vault.seals.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_refused_acknowledgement_leaves_everything_noted() {
    let (_dir, store, vault, auth) = auth("push-auth-key-refused");
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    name_key(&auth, PHONE, PHONE_PK).await;
    let noted = PushPhoneAck {
        key_ids: vec![MAC_SENDER_KEY_ID.into()],
        seal_key: Some(PHONE_PK.into()),
        ..Default::default()
    };
    let key = "a1".repeat(32);
    for (params, code) in [
        (json!({"sealKey": "a1".repeat(31)}), INVALID_PARAMS),
        (json!({"sealKey": "a1".repeat(33)}), INVALID_PARAMS),
        (json!({"sealKey": "A1".repeat(32)}), INVALID_PARAMS),
        (json!({"sealKey": "zz".repeat(32)}), INVALID_PARAMS),
        (json!({"sealKey": "00".repeat(32)}), INVALID_PARAMS),
        (json!({"sealKey": null}), INVALID_PARAMS),
        (json!({"sealKey": [key]}), INVALID_PARAMS),
        (json!({"sealKey": key, "secretIds": []}), INVALID_PARAMS),
        (json!({"sealKey": key, "sealkey": key}), INVALID_PARAMS),
        (
            json!({"sealKey": key, "keyIds": ["ffffffffffffffff"]}),
            UNKNOWN_SENDER_KEY,
        ),
    ] {
        let mut params = params;
        if params.get("keyIds").is_none() {
            params["keyIds"] = json!([SECOND_SENDER_KEY_ID]);
        }
        let error = auth
            .serve_phone_op(OP_SENDER_KEY_ACK, &params, Some(PHONE), 11)
            .await
            .unwrap_err();
        assert_eq!(error.code, code, "{params}");
        assert_eq!(store.push_phone_ack(PHONE).unwrap(), noted, "{params}");
    }
}

/// A vault whose first read waits until the test releases it.
struct HeldVault {
    vault: Arc<LabVault>,
    first: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl SenderKeyVault for HeldVault {
    fn public_key<'a>(
        &'a self,
        record_id: &'a str,
    ) -> PushFuture<'a, Result<CredentialPublicKey, String>> {
        Box::pin(async move {
            if self.first.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.vault.public_key(record_id).await
        })
    }

    fn seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> PushFuture<'a, Result<CredentialSeal, CredentialResolverError>> {
        self.vault.seal(request)
    }
}

#[tokio::test]
async fn an_acknowledgement_that_waits_for_the_vault_cannot_overwrite_a_newer_one() {
    let (_dir, store) = test_store("push-auth-ack-order");
    let vault = Arc::new(HeldVault {
        vault: LabVault::new(),
        first: AtomicBool::new(true),
        entered: Default::default(),
        release: Default::default(),
    });
    let auth = Arc::new(PushAuth::new(store.clone(), vault.clone()));
    let (older, newer) = ("a1".repeat(32), "b2".repeat(32));
    let send = |key: String| {
        let auth = auth.clone();
        tokio::spawn(async move { name_key(&auth, PHONE, &key).await })
    };
    let first = send(older);
    vault.entered.notified().await;
    let second = send(newer.clone());
    // Let the newer one run as far as it can while the older one waits.
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    vault.release.notify_one();
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(store.push_phone_ack(PHONE).unwrap().seal_key, Some(newer));
}

#[test]
fn the_source_of_a_sealing_key_is_logged_once_per_phone_and_process() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "runtime_tests::others::push_auth::seal_key_tests::seal_key_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("seal_key"))
        .collect();
    assert_eq!(
        lines,
        [
            "[push] seal_key source=phone service_key=differs phone=425ed4e4",
            "[push] seal_key source=service phone=8a83665f",
        ]
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn seal_key_logging_fixture() {
    let (_dir, store, vault, auth) = auth("push-auth-key-log");
    const UNNAMED: &str = "8a83665f3798727f14f92ad0e6c99fda";
    const AGREED: &str = "c4ed6cc9444165adc1760e90422af0c0";
    name_key(&auth, PHONE, PHONE_PK).await;
    name_key(&auth, AGREED, PHONE_PK).await;
    acknowledge(&auth, UNNAMED, &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    for _ in 0..2 {
        // A new authority in the same process must not repeat the lines.
        let auth = Arc::new(PushAuth::new(store.clone(), vault.clone()));
        send_both_ways(&auth, answered_phone(PHONE, Some(json!(SERVICE_PK)))).await;
        send_both_ways(&auth, answered_phone(PHONE, None)).await;
        send_both_ways(&auth, answered_phone(UNNAMED, Some(json!(SERVICE_PK)))).await;
        send_both_ways(&auth, answered_phone(AGREED, Some(json!(PHONE_PK)))).await;
    }
}

const SAMPLE_DIR: &str = "../../test-vectors/push-sender-keys-v2";

/// Both operations with a sealing key, recorded from the real handler. Set
/// `UPDATE_PUSH_SENDER_KEYS_VECTORS=1` to write the files anew.
#[tokio::test]
async fn seal_key_op_samples_are_the_ops_output() {
    use sha2::{Digest, Sha256};

    let (_dir, store, _vault, auth) = auth("push-sender-keys-v2");
    let (first, second) = ("a1".repeat(32), "b2".repeat(32));
    let acks = |seal_key: &str| json!({"keyIds": [MAC_SENDER_KEY_ID], "sealKey": seal_key});
    let mut files = std::collections::BTreeMap::new();
    for (name, method, params, noted) in [
        ("sender-keys", OP_SENDER_KEYS, json!({}), None),
        (
            "ack-with-seal-key",
            OP_SENDER_KEY_ACK,
            acks(&first),
            Some(&first),
        ),
        (
            "ack-another-seal-key",
            OP_SENDER_KEY_ACK,
            acks(&second),
            Some(&second),
        ),
        (
            "ack-seal-key-wrong-length",
            OP_SENDER_KEY_ACK,
            acks(&"a1".repeat(31)),
            Some(&second),
        ),
        (
            "ack-seal-key-uppercase",
            OP_SENDER_KEY_ACK,
            acks(&"A1".repeat(32)),
            Some(&second),
        ),
        (
            "ack-seal-key-all-zeros",
            OP_SENDER_KEY_ACK,
            acks(&"00".repeat(32)),
            Some(&second),
        ),
        (
            "ack-without-seal-key",
            OP_SENDER_KEY_ACK,
            ack_ids(&[MAC_SENDER_KEY_ID]),
            None,
        ),
    ] {
        let mut sample = json!({"method": method, "params": params});
        match auth.serve_phone_op(method, &params, Some(PHONE), 10).await {
            Ok(result) => sample["result"] = result,
            Err(error) => sample["error"] = error_wire(error),
        }
        assert_eq!(
            store.push_phone_ack(PHONE).unwrap().seal_key.as_ref(),
            noted,
            "{name}"
        );
        files.insert(
            format!("{name}.json"),
            serde_json::to_string_pretty(&sample).unwrap() + "\n",
        );
    }
    let sums: String = files
        .iter()
        .map(|(name, text)| format!("{:x}  {name}\n", Sha256::digest(text)))
        .collect();
    files.insert("SHA256SUMS".into(), sums);

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(SAMPLE_DIR);
    if std::env::var_os("UPDATE_PUSH_SENDER_KEYS_VECTORS").is_some() {
        for (name, text) in &files {
            std::fs::write(dir.join(name), text).unwrap();
        }
    }
    for (name, text) in &files {
        assert_eq!(
            &std::fs::read_to_string(dir.join(name)).unwrap(),
            text,
            "push-sender-keys-v2/{name} changed"
        );
    }
}
