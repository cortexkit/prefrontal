//! Which seal an alert gets, and what the answers to it change.

use super::*;

/// The version and the sender key id an envelope names.
fn header(envelope: &[u8]) -> (u8, String) {
    (envelope[0], hex(&envelope[1..9]))
}

fn opens_version_3(envelope: &[u8], key: &LabKey, phone: &str) -> Option<Vec<u8>> {
    cortexkit_push_seal::open_auth_psk(
        &bytes::<32>(PHONE_SK),
        &key.public,
        &key.secret(phone),
        envelope,
    )
    .ok()
}

fn opens_version_2(envelope: &[u8], key: &LabKey) -> Option<Vec<u8>> {
    cortexkit_push_seal::open_auth(&bytes::<32>(PHONE_SK), &key.public, envelope).ok()
}

struct OnePhone;

impl PushTargetsLookup for OnePhone {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async {
            Ok(vec![PushTarget {
                fingerprint: PHONE.into(),
                name: "iPhone".into(),
                target_x25519_pubkey_hex: "31".repeat(32),
                push: PushDeviceReadResult::Ready {
                    push_seal_pubkey: PHONE_PK.into(),
                    routes: vec![PushDeviceRoute {
                        environment: PushRouteEnvironment::Production,
                        platform_token: "route".into(),
                    }],
                },
            }])
        })
    }
}

/// Keeps what was submitted and answers with `reply`.
#[derive(Clone)]
struct Devices {
    reply: Arc<Mutex<Value>>,
    submitted: Arc<Mutex<Vec<PushSubmission>>>,
}

impl Devices {
    fn answering(reply: Value) -> Self {
        Self {
            reply: Arc::new(Mutex::new(reply)),
            submitted: Arc::default(),
        }
    }

    fn take(&self) -> Vec<PushSubmission> {
        std::mem::take(&mut *self.submitted.lock().unwrap())
    }
}

impl PushTransport for Devices {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.submitted.lock().unwrap().push(submission);
        let reply = self.reply.lock().unwrap().clone();
        Box::pin(async { reply })
    }
}

fn sender(rig: &Rig, devices: &Devices) -> PushSender<Devices> {
    PushSender::with_authority(devices.clone(), Arc::new(OnePhone), rig.auth.clone())
}

fn message(text: &str) -> Value {
    json!({"kind": "agent_message", "excerpt": text, "eventAtMs": 1000})
}

/// Send one alert and give its receipt.
async fn send(sender: &PushSender<Devices>, text: &str, now: i64) -> String {
    let prepared = sender
        .prepare_agent_message("m:1", message(text), now, Default::default())
        .await;
    let results = sender.deliver(prepared, now, &HashSet::new()).await;
    assert_eq!(results.len(), 1);
    results[0].apns_status.clone()
}

/// With an older vault nothing about the requests may change, also when
/// Connected Devices already takes version 3.
#[tokio::test]
async fn an_older_vault_gets_exactly_the_requests_of_before() {
    for submit_v3 in [Some(false), Some(true)] {
        let announced = Announced {
            vault_secrets: Some(false),
            submit_v3,
        };
        let rig = rig("push-older-vault", announced, vec![first_key()]);
        let reply = rig.keys().await.unwrap();
        assert_eq!(
            reply,
            json!({
                "keys": [{
                    "keyId": first_key().id(),
                    "publicKey": hex(&first_key().public),
                    "state": "current",
                }],
                "ack_members": ["sealKey"],
            })
        );
        let ack = json!({"keyIds": [first_key().id()], "sealKey": PHONE_PK});
        assert_eq!(
            rig.acknowledge(PHONE, ack.clone()).await.unwrap(),
            json!({"sealWith": first_key().id()})
        );
        // The member is unknown to a computer whose vault has no secrets.
        let mut with_secrets = ack;
        with_secrets["secretIds"] = json!({});
        let error = rig.acknowledge(PHONE, with_secrets).await.unwrap_err();
        assert_eq!(
            (error.code, error.message.as_str()),
            (INVALID_PARAMS, "unknown field secretIds")
        );

        let devices = Devices::answering(json!({"ok": true}));
        let sender = sender(&rig, &devices);
        assert_eq!(send(&sender, "one", 1000).await, "200");
        assert_eq!(send(&sender, "two", 2000).await, "200");
        rig.auth
            .tend_sender_keys(&OnePhone, RECORDED_AT + 400 * DAY)
            .await;

        let seal = |text: &str, stamp: i64| {
            let mut plaintext = message(text);
            plaintext["eventAtMs"] = json!(stamp);
            json!({
                "op": "seal",
                "credential_id": "kem:mac-push:1",
                "recipient": PHONE_PK,
                "info": "cortexkit-push-seal/v2/auth",
                "aad": format!("02{}", first_key().id()),
                "plaintext": plaintext.to_string(),
            })
        };
        assert_eq!(
            rig.vault.take_calls(),
            [
                json!({"op": "public_key", "credential_id": "kem:mac-push:1"}),
                seal("one", 1000),
                seal("two", 1001),
            ],
            "{submit_v3:?}"
        );
        for submission in devices.take() {
            let envelope = &submission.sealed_payload;
            assert_eq!(header(envelope), (2, first_key().id()));
            assert!(opens_version_2(envelope, &first_key()).is_some());
            assert_eq!(
                submission.request().unwrap(),
                json!({"method": "callosum.push_submit", "params": {
                    "target_x25519_pubkey_hex": "31".repeat(32),
                    "environment": "production",
                    "sealed_payload_base64":
                        base64::engine::general_purpose::STANDARD.encode(envelope),
                    "kind": "notice",
                    "collapse_id": "m:1",
                    "interruption_level": "active",
                }})
            );
        }
    }
}

/// Every combination of the two announcements, a key with or without a secret
/// and a noted secret or none, with one key and with two.
#[test]
fn the_seal_follows_the_table() {
    fn served(name: &str, current: bool, has_secret: bool) -> ServedSenderKey {
        ServedSenderKey {
            record_id: name.into(),
            key: SenderPublicKey {
                key_id: name.into(),
                public_key: [0; 32],
            },
            current,
            has_secret,
        }
    }
    // For each key: whether it has a secret, and whether the phone noted one.
    // `None` as the older key: there is only one key. Expected when both
    // announcements are there: the key, and the missing part or version 3.
    const NO_KEY_SECRET: Option<&str> = Some("key_without_secret");
    const NO_PHONE_SECRET: Option<&str> = Some("phone_without_secret");
    #[rustfmt::skip]
    let table = [
        ((true, true), None, "newer", None),
        ((true, false), None, "newer", NO_PHONE_SECRET),
        ((false, true), None, "newer", NO_KEY_SECRET),
        ((false, false), None, "newer", NO_KEY_SECRET),
        ((true, true), Some((true, true)), "newer", None),
        ((true, true), Some((true, false)), "newer", None),
        ((true, true), Some((false, true)), "newer", None),
        ((true, true), Some((false, false)), "newer", None),
        ((true, false), Some((true, true)), "older", None),
        ((true, false), Some((true, false)), "newer", NO_PHONE_SECRET),
        ((true, false), Some((false, true)), "newer", NO_PHONE_SECRET),
        ((true, false), Some((false, false)), "newer", NO_PHONE_SECRET),
        ((false, true), Some((true, true)), "older", None),
        ((false, true), Some((true, false)), "newer", NO_PHONE_SECRET),
        ((false, true), Some((false, true)), "newer", NO_KEY_SECRET),
        ((false, true), Some((false, false)), "newer", NO_KEY_SECRET),
        ((false, false), Some((true, true)), "older", None),
        ((false, false), Some((true, false)), "newer", NO_PHONE_SECRET),
        ((false, false), Some((false, true)), "newer", NO_KEY_SECRET),
        ((false, false), Some((false, false)), "newer", NO_KEY_SECRET),
    ];
    for (newer, older, key, missing) in table {
        let keys: Vec<_> = [("newer", Some(newer)), ("older", older)]
            .into_iter()
            .filter_map(|(name, state)| Some(served(name, name == "newer", state?.0)))
            .collect();
        let noted = PushPhoneAck {
            key_ids: vec!["newer".into(), "older".into()],
            seal_key: None,
            secret_ids: [("newer", Some(newer)), ("older", older)]
                .into_iter()
                .filter(|(_, state)| state.is_some_and(|(_, noted)| noted))
                .map(|(name, _)| (name.to_owned(), format!("secret of {name}")))
                .collect(),
        };
        for (vault_secrets, submit_v3) in
            [(true, true), (false, true), (true, false), (false, false)]
        {
            let announced = Announced {
                vault_secrets: Some(vault_secrets),
                submit_v3: Some(submit_v3),
            };
            // Without both announcements it's the newest key in version 2, and
            // Connected Devices is named first.
            let (key, missing) = match (vault_secrets, submit_v3) {
                (true, true) => (key, missing),
                (_, false) => ("newer", Some("devices_module")),
                (false, true) => ("newer", Some("vault")),
            };
            let row = format!("{newer:?} {older:?} {announced:?}");
            let choice = choose_seal(&keys, &noted, announced).unwrap();
            assert_eq!(choice.key.key.key_id, key, "{row}");
            assert_eq!(
                choice.secret_id.map(str::to_owned),
                missing.is_none().then(|| format!("secret of {key}")),
                "{row}"
            );
            let served = Served {
                keys: keys.clone(),
                announced,
            };
            let state = seals::phone_seal(&served, &noted);
            assert_eq!(state.missing, missing, "{row}");
            assert_eq!(
                state.seal,
                if missing.is_none() { "v3" } else { "v2" },
                "{row}"
            );
        }
    }

    // Only acknowledged keys count, whatever else is there.
    let keys = [served("newer", true, true), served("older", false, true)];
    for (held, secrets, expected) in [
        (vec!["older"], vec!["older"], Some(("older", true))),
        (vec!["older"], vec![], Some(("older", false))),
        (vec!["gone"], vec!["gone"], None),
        (vec![], vec![], None),
    ] {
        let noted = PushPhoneAck {
            key_ids: held.iter().map(|id| id.to_string()).collect(),
            seal_key: None,
            secret_ids: secrets
                .iter()
                .map(|id| (id.to_string(), "secret".to_owned()))
                .collect(),
        };
        let choice = choose_seal(&keys, &noted, BOTH);
        assert_eq!(
            choice.map(|choice| (choice.key.key.key_id.as_str(), choice.secret_id.is_some())),
            expected,
            "{held:?}"
        );
        if expected.is_none() {
            let served = Served {
                keys: keys.to_vec(),
                announced: BOTH,
            };
            let state = seals::phone_seal(&served, &noted);
            assert_eq!((state.seal, state.missing), ("none", Some("no_common_key")));
        }
    }
}

#[tokio::test]
async fn a_version_3_alert_opens_only_with_the_phones_secret() {
    let rig = rig("push-v3-opens", BOTH, vec![second_key(), first_key()]);
    let reply = rig.keys().await.unwrap();
    assert_eq!(reply["ack_members"], json!(["sealKey", "secretIds"]));
    rig.hold(PHONE, &[&second_key(), &first_key()]).await;

    let devices = Devices::answering(json!({"ok": true}));
    assert_eq!(send(&sender(&rig, &devices), "hello", 1000).await, "200");
    let [submission] = &devices.take()[..] else {
        panic!("one submission");
    };
    let envelope = &submission.sealed_payload;
    assert_eq!(header(envelope), (3, second_key().id()));
    let opened = opens_version_3(envelope, &second_key(), PHONE).expect("the phone opens it");
    assert_eq!(
        serde_json::from_slice::<Value>(&opened).unwrap()["excerpt"],
        "hello"
    );
    assert!(opens_version_3(envelope, &second_key(), OTHER_PHONE).is_none());
    assert!(opens_version_2(envelope, &second_key()).is_none());

    let request = submission.request().unwrap();
    assert_eq!(request["params"]["collapse_id"], "m:1");
    let calls = rig.vault.take_calls();
    let seal = calls.iter().find(|call| call["op"] == "seal").unwrap();
    assert_eq!(seal["info"], "cortexkit-push-seal/v3/auth-psk");
    assert_eq!(seal["aad"], format!("03{}", second_key().id()));
    assert_eq!(
        seal["phone"],
        json!({"fingerprint": PHONE, "psk_id": "fa8fdd754d264be7"})
    );
}

/// The largest alert fits in version 3 as it does in version 2.
#[tokio::test]
async fn version_3_has_the_size_limits_of_version_2() {
    let rig = rig("push-v3-size", BOTH, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    let largest = vec![b'x'; cortexkit_push_seal::MAX_PLAINTEXT_BYTES];
    let SealOutcome::Sealed(envelope) = rig.auth.seal_for(PHONE, "", &largest).await else {
        panic!("the largest text is sealed");
    };
    assert_eq!((envelope[0], envelope.len()), (3, 2105));
    let larger = vec![b'x'; cortexkit_push_seal::MAX_PLAINTEXT_BYTES + 1];
    assert!(matches!(
        rig.auth.seal_for(PHONE, "", &larger).await,
        SealOutcome::Invalid(_)
    ));
}

/// The vault doesn't know the noted secret, for instance after an older backup
/// was restored: this alert goes out at once in version 2, exactly once.
#[tokio::test]
async fn an_unknown_secret_sends_the_same_alert_once_in_version_2() {
    let rig = rig("push-secret-unknown", BOTH, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    rig.vault.keys.lock().unwrap()[0].root = Some([0xc2; 32]);

    let devices = Devices::answering(json!({"ok": true}));
    let sender = sender(&rig, &devices);
    assert_eq!(send(&sender, "hello", 1000).await, "200");
    let submissions = devices.take();
    assert_eq!(submissions.len(), 1);
    assert_eq!(submissions[0].collapse_id, "m:1");
    let envelope = &submissions[0].sealed_payload;
    assert_eq!(header(envelope), (2, second_key().id()));

    let calls = rig.vault.take_calls();
    let seals: Vec<_> = calls.iter().filter(|call| call["op"] == "seal").collect();
    assert_eq!(seals.len(), 2);
    assert_eq!(seals[0]["plaintext"], seals[1]["plaintext"]);
    let opened = opens_version_2(envelope, &second_key()).unwrap();
    assert_eq!(String::from_utf8(opened).unwrap(), seals[1]["plaintext"]);

    // Only the secret's id is gone; the phone still gets the next alert.
    let noted = rig.store.push_phone_ack(PHONE).unwrap();
    assert_eq!(noted.key_ids, [second_key().id()]);
    assert!(noted.secret_ids.is_empty());
    assert_eq!(
        rig.auth.push_seals(),
        json!([{"phone": "11111111", "seal": "v2", "missing": "phone_without_secret"}])
    );
    send(&sender, "again", 2000).await;
    assert_eq!(rig.vault.count("seal"), 1);
    assert_eq!(devices.take()[0].sealed_payload[0], 2);
}

/// With two keys, version 2 uses the newest one the phone holds, also when it
/// was the older one's secret that the vault didn't know.
#[tokio::test]
async fn an_unknown_secret_of_the_older_key_falls_back_to_the_newest_key() {
    let older = LabKey::new("kem:mac-push:1", 0x31, Some(0xc1), 1);
    let rig = rig("push-secret-older", BOTH, vec![second_key(), older.clone()]);
    let params = json!({
        "keyIds": [second_key().id(), older.id()],
        "sealKey": PHONE_PK,
        "secretIds": {older.id(): "0123456789abcdef"},
    });
    assert_eq!(
        rig.acknowledge(PHONE, params).await.unwrap(),
        json!({"sealWith": older.id()})
    );
    let SealOutcome::Sealed(envelope) = rig.auth.seal_for(PHONE, "", b"{}").await else {
        panic!("the alert is sealed");
    };
    assert_eq!(header(&envelope), (2, second_key().id()));
    assert!(rig.noted_secrets(PHONE).is_empty());
}

#[tokio::test]
async fn a_secret_named_while_the_vault_refused_the_older_one_stays() {
    let rig = rig("push-secret-newer", BOTH, vec![second_key()]);
    rig.acknowledge(
        PHONE,
        json!({
            "keyIds": [second_key().id()],
            "sealKey": PHONE_PK,
            "secretIds": {second_key().id(): "0123456789abcdef"},
        }),
    )
    .await
    .unwrap();
    let newer: BTreeMap<_, _> = [(second_key().id(), second_key().secret_id(PHONE))].into();
    let (store, named) = (rig.store.clone(), newer.clone());
    *rig.vault.on_seal.lock().unwrap() = Some(Box::new(move || {
        store
            .replace_push_sender_key_acks(PHONE, &[second_key().id()], Some(PHONE_PK), &named, 2)
            .unwrap();
    }));
    let SealOutcome::Sealed(envelope) = rig.auth.seal_for(PHONE, "", b"{}").await else {
        panic!("the alert is sealed");
    };
    assert_eq!(envelope[0], 2, "this alert goes out at once");
    assert_eq!(rig.noted_secrets(PHONE), newer);
    let SealOutcome::Sealed(envelope) = rig.auth.seal_for(PHONE, "", b"{}").await else {
        panic!("the alert is sealed");
    };
    assert_eq!(envelope[0], 3);
}

/// Connected Devices' answer to a version it doesn't know, recorded before it
/// took version 3.
fn unknown_version_refusal() -> Value {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../../test-vectors/push-submit-v1/sealed-versions.json"
    ))
    .unwrap();
    cases
        .into_iter()
        .find(|case| case["name"] == "version_3_refused")
        .unwrap()["refusal"]
        .clone()
}

/// The same answer since Connected Devices names the reason in a field of its
/// own. The sentence may then change.
fn unknown_version_reason() -> Value {
    json!({
        "code": "fed_bad_request",
        "message": "another sentence",
        "detail": {"reason": "unknown_version"},
    })
}

/// Whoever controls the push service must not be able to ask for the weaker
/// seal, so no answer to a version 3 alert leads to version 2.
#[tokio::test]
async fn no_answer_of_the_service_leads_back_to_version_2() {
    let hosted = |code: &str, retryable: bool| {
        (
            json!({"ok": false, "error": code, "retryable": retryable, "observed_status": 400}),
            retryable,
        )
    };
    let repeats = |reply: Value| (reply, true);
    for (reply, repeated) in [
        // These two mean that version 3 isn't known there. They're final for
        // the sender of the answer, but the alert would come through once that
        // part is updated, so it's repeated.
        repeats(hosted("unknown_version", false).0),
        repeats(unknown_version_refusal()),
        repeats(unknown_version_reason()),
        // A stated reason counts before the sentence.
        (
            {
                let mut other = unknown_version_refusal();
                other["detail"] = json!({"reason": "too_short"});
                other
            },
            false,
        ),
        hosted("no_route", false),
        hosted("too_large", false),
        hosted("not_permitted", false),
        hosted("key_mismatch", false),
        hosted("token_rejected", false),
        hosted("upstream_rejected", false),
        hosted("rendezvous_refused", false),
        hosted("rate_limited", true),
        hosted("upstream_unavailable", true),
        hosted("upstream_indeterminate", true),
        hosted("rendezvous_unavailable", true),
        hosted("rendezvous_indeterminate", true),
        hosted("internal", true),
        (
            json!({"code": "fed_bad_request", "message": "params must be empty"}),
            false,
        ),
        (
            json!({"code": "fed_not_authorized", "message": "refused"}),
            false,
        ),
        (json!({"code": "fed_target_unavailable"}), true),
        (json!({"unexpected": true}), false),
    ] {
        let rig = rig("push-refused", BOTH, vec![second_key()]);
        rig.hold(PHONE, &[&second_key()]).await;
        let secrets = rig.noted_secrets(PHONE);
        let devices = Devices::answering(reply.clone());
        let status = send(&sender(&rig, &devices), "one", 1000).await;
        assert_eq!(
            prefrontal_core_store::is_retryable_push_status(&status),
            repeated,
            "{reply}: {status}"
        );
        assert_eq!(rig.noted_secrets(PHONE), secrets, "{reply}");

        // The next try, as after a restart: nothing about the route is kept.
        devices.take();
        *devices.reply.lock().unwrap() = json!({"ok": true});
        assert_eq!(send(&sender(&rig, &devices), "one", 2000).await, "200");
        let [submission] = &devices.take()[..] else {
            panic!("one submission");
        };
        assert_eq!(submission.collapse_id, "m:1", "{reply}");
        assert!(
            opens_version_3(&submission.sealed_payload, &second_key(), PHONE).is_some(),
            "{reply}"
        );
    }
}

/// A version 2 alert that is refused for its version stays as final as before.
#[tokio::test]
async fn an_unknown_version_repeats_only_a_version_3_alert() {
    let announced = Announced {
        submit_v3: Some(false),
        ..BOTH
    };
    let rig = rig("push-refused-v2", announced, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    for reply in [
        json!({"ok": false, "error": "unknown_version", "retryable": false}),
        unknown_version_refusal(),
        unknown_version_reason(),
    ] {
        let devices = Devices::answering(reply);
        let status = send(&sender(&rig, &devices), "one", 1000).await;
        assert!(status.starts_with("terminal:"), "{status}");
        assert_eq!(devices.take()[0].sealed_payload[0], 2);
    }
}

#[tokio::test]
async fn health_names_a_refused_version_until_an_alert_is_accepted() {
    let rig = rig("push-refused-health", BOTH, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    let devices = Devices::answering(Value::Null);
    let answer = |reply: Value| {
        *devices.reply.lock().unwrap() = reply;
        // A new sender doesn't wait for the route's backoff.
        let sender = sender(&rig, &devices);
        async move { send(&sender, "one", 1000).await }
    };
    let v3 = json!([{"phone": "11111111", "seal": "v3"}]);
    let refused = json!([{"phone": "11111111", "seal": "v3", "refused": "unknown_version"}]);
    let unknown = json!({"ok": false, "error": "unknown_version", "retryable": false});
    assert_eq!(rig.auth.push_seals(), v3);
    for (reply, health) in [
        (unknown.clone(), &refused),
        (
            json!({"ok": false, "error": "rate_limited", "retryable": true}),
            &refused,
        ),
        (json!({"ok": true}), &v3),
        (unknown_version_refusal(), &refused),
        (json!({"ok": true}), &v3),
    ] {
        answer(reply.clone()).await;
        assert_eq!(&rig.auth.push_seals(), health, "{reply}");
    }
}

/// A "Verify it's you" alert is repeated for the same two answers.
#[tokio::test]
async fn a_confirmation_alert_waits_for_a_service_that_learns_version_3() {
    let rig = rig("push-refused-confirmation", BOTH, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    let unknown = json!({"ok": false, "error": "unknown_version", "retryable": false});
    for (reply, repeated) in [
        (unknown, true),
        (unknown_version_refusal(), true),
        (unknown_version_reason(), true),
        (
            json!({"ok": false, "error": "token_rejected", "retryable": false}),
            false,
        ),
    ] {
        let devices = Devices::answering(reply.clone());
        let sender = sender(&rig, &devices);
        let kind = PushKind::ConfirmationWaiting {
            expires_at_ms: 60_000,
        };
        let submission = sender
            .prepare_confirmation(PHONE, kind, "confirmation", b"{}")
            .await
            .ok()
            .unwrap();
        assert_eq!(submission.sealed_payload[0], 3);
        assert_eq!(
            submission.request_at(1).unwrap()["params"]["expires_at_ms"],
            "60000"
        );
        let outcome = sender.submit_confirmation(PHONE, submission, 1).await;
        assert_eq!(
            matches!(outcome, ConfirmationSubmitOutcome::Retry { delay_ms: None }),
            repeated,
            "{reply}"
        );
    }
}

/// Until Connected Devices was seen running nobody knows which versions it
/// takes. The alert waits as it does when Connected Devices can't be reached.
#[tokio::test]
async fn nothing_is_sealed_before_connected_devices_was_seen() {
    let announced = Announced {
        submit_v3: None,
        ..BOTH
    };
    let rig = rig("push-devices-unseen", announced, vec![second_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    let devices = Devices::answering(json!({"ok": true}));
    let sender = sender(&rig, &devices);
    let prepared = sender
        .prepare_agent_message("m:1", message("one"), 1, Default::default())
        .await;
    assert!(prepared.roster_unavailable());
    let results = sender.deliver(prepared, 1, &HashSet::new()).await;
    assert_eq!(results[0].device, ROSTER_READ_DEVICE);
    assert!(matches!(
        sender
            .prepare_confirmation(PHONE, PushKind::ConfirmationRetraction, "c", b"{}")
            .await,
        Err(ConfirmationPreparationError::Retry)
    ));
    assert!(devices.take().is_empty());
    assert_eq!(rig.vault.count("seal"), 0);
}

#[tokio::test]
async fn an_acknowledgement_takes_all_secret_ids_or_nothing() {
    let rig = rig("push-ack-secrets", BOTH, vec![second_key(), first_key()]);
    rig.hold(PHONE, &[&second_key()]).await;
    let noted = rig.store.push_phone_ack(PHONE).unwrap();
    let (newer, older) = (second_key().id(), first_key().id());
    let good = "0123456789abcdef";
    for secret_ids in [
        json!({&older: good}),
        json!({&newer: good, "ffffffffffffffff": good}),
        json!({&newer: &good[..14]}),
        json!({&newer: format!("{good}01")}),
        json!({&newer: good.to_uppercase()}),
        json!({&newer: "0123456789abcdeg"}),
        json!({&newer: null}),
        json!({&newer: 1}),
        json!([good]),
        json!(good),
        Value::Null,
    ] {
        let params =
            json!({"keyIds": [&newer], "sealKey": "a1".repeat(32), "secretIds": secret_ids});
        let error = rig.acknowledge(PHONE, params).await.unwrap_err();
        assert_eq!(error.code, INVALID_PARAMS, "{secret_ids}");
        assert!(!error.message.contains(&good[..14]), "{}", error.message);
        assert_eq!(
            rig.store.push_phone_ack(PHONE).unwrap(),
            noted,
            "{secret_ids}"
        );
    }

    // The reply names the key the next alert uses, by the same choice.
    for (secret_ids, seal_with, version) in [
        (json!({}), &newer, 2),
        (json!({&newer: second_key().secret_id(PHONE)}), &newer, 3),
    ] {
        let params = json!({
            "keyIds": [&newer, &older], "sealKey": PHONE_PK, "secretIds": secret_ids,
        });
        let reply = rig.acknowledge(PHONE, params.clone()).await.unwrap();
        assert_eq!(reply, json!({"sealWith": seal_with}));
        let SealOutcome::Sealed(envelope) = rig.auth.seal_for(PHONE, "", b"{}").await else {
            panic!("the alert is sealed");
        };
        assert_eq!(header(&envelope), (version, seal_with.clone()));

        // An app repeats its acknowledgement often.
        let writes = rig.store.writer_access_call_count();
        rig.acknowledge(PHONE, params).await.unwrap();
        assert_eq!(rig.store.writer_access_call_count(), writes);
    }

    // Without the member the noted ids go.
    rig.acknowledge(PHONE, json!({"keyIds": [&newer]}))
        .await
        .unwrap();
    assert!(rig.noted_secrets(PHONE).is_empty());
}

/// After the start health is known without an alert or a phone, and it names
/// nothing but the start of a fingerprint.
#[tokio::test]
async fn health_is_worked_out_after_the_start_and_holds_no_secret() {
    let rig = rig("push-health", BOTH, vec![second_key()]);
    for (phone, secret) in [(PHONE, true), (OTHER_PHONE, false)] {
        let secrets = secret.then(|| (second_key().id(), second_key().secret_id(phone)));
        rig.store
            .replace_push_sender_key_acks(
                phone,
                &[second_key().id()],
                Some(PHONE_PK),
                &secrets.into_iter().collect(),
                1,
            )
            .unwrap();
    }
    assert_eq!(rig.auth.push_seals(), json!([]));
    rig.auth.tend_sender_keys(&OnePhone, RECORDED_AT).await;
    let health = rig.auth.push_seals();
    assert_eq!(
        health,
        json!([
            {"phone": "00112233", "seal": "v2", "missing": "phone_without_secret"},
            {"phone": "11111111", "seal": "v3"},
        ])
    );
    let text = health.to_string();
    for private in [
        PHONE,
        PHONE_PK,
        &second_key().id(),
        &second_key().secret_id(PHONE),
    ] {
        assert!(!text.contains(private));
    }
}
