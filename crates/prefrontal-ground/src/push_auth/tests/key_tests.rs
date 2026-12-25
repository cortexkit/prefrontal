//! Which keys exist, how the first one and the next one are made, and when the
//! older one is retired.

use super::*;

/// The paired phones, and whether the list says it is complete.
struct Paired(Option<Vec<&'static str>>, AtomicUsize);

impl Paired {
    fn all(phones: &[&'static str]) -> Self {
        Self(Some(phones.to_vec()), AtomicUsize::new(0))
    }

    fn incomplete() -> Self {
        Self(None, AtomicUsize::new(0))
    }
}

impl PushTargetsLookup for Paired {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async { panic!("looking after the keys sends nothing") })
    }

    fn read_all_paired(&self) -> PushFuture<'_, Option<Vec<String>>> {
        self.1.fetch_add(1, SeqCst);
        let phones = self
            .0
            .as_ref()
            .map(|phones| phones.iter().map(|phone| phone.to_string()).collect());
        Box::pin(async { phones })
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_of_the_list_is_never_an_empty_list() {
    let rig = rig("push-keys-down", BOTH, vec![second_key(), first_key()]);
    rig.hold(PHONE, &[&second_key(), &first_key()]).await;
    rig.vault.list_down.store(true, SeqCst);
    assert_eq!(rig.keys().await.unwrap_err().code, SENDER_KEYS_UNAVAILABLE);
    let error = rig
        .acknowledge(PHONE, json!({"keyIds": [first_key().id()]}))
        .await
        .unwrap_err();
    assert_eq!(error.code, SENDER_KEYS_UNAVAILABLE);
    assert_eq!(rig.store.push_phone_ack(PHONE).unwrap().key_ids.len(), 2);
    assert_eq!(
        rig.auth.seal_for(PHONE, "", b"{}").await,
        SealOutcome::Unavailable("sender_keys_unavailable".into())
    );
    // It isn't read as a computer without keys either.
    assert_eq!(rig.vault.count("next"), 0);
    assert_eq!(rig.vault.count("seal"), 0);
}

#[tokio::test]
async fn a_vault_that_was_not_seen_running_is_not_asked() {
    for submit_v3 in [None, Some(false), Some(true)] {
        let announced = Announced {
            vault_secrets: None,
            submit_v3,
        };
        let rig = rig("push-keys-unseen", announced, vec![first_key()]);
        rig.store
            .replace_push_sender_key_acks(
                PHONE,
                &[first_key().id()],
                Some(PHONE_PK),
                &BTreeMap::new(),
                1,
            )
            .unwrap();
        assert_eq!(rig.keys().await.unwrap_err().code, SENDER_KEYS_UNAVAILABLE);
        rig.auth.tend_sender_keys(&Paired::incomplete(), 1).await;
        assert!(matches!(
            rig.auth.seal_for(PHONE, "", b"{}").await,
            SealOutcome::Unavailable(_)
        ));
        assert!(rig.vault.take_calls().is_empty());
    }
}

#[tokio::test]
async fn the_list_is_read_anew_each_time_and_the_newest_key_is_current() {
    let rig = rig("push-keys-anew", BOTH, vec![second_key(), first_key()]);
    let states = |reply: Value| -> Vec<(String, String)> {
        reply["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| {
                let text = |name: &str| key[name].as_str().unwrap().to_owned();
                (text("keyId"), text("state"))
            })
            .collect()
    };
    assert_eq!(
        states(rig.keys().await.unwrap()),
        [
            (second_key().id(), "current".into()),
            (first_key().id(), "retiring".into())
        ]
    );
    rig.vault.keys.lock().unwrap().remove(0);
    assert_eq!(
        states(rig.keys().await.unwrap()),
        [(first_key().id(), "current".into())]
    );
    assert_eq!(rig.vault.count("list"), 2);
}

#[tokio::test]
async fn a_computer_without_a_key_gets_one_even_when_two_phones_ask_at_once() {
    let rig = rig("push-keys-first", BOTH, vec![]);
    let (one, two) = tokio::join!(rig.keys(), rig.keys());
    for reply in [one.unwrap(), two.unwrap()] {
        assert_eq!(reply["keys"].as_array().unwrap().len(), 1);
        assert_eq!(reply["keys"][0]["keyId"], second_key().id());
    }
    assert_eq!(rig.vault.count("next"), 1);
    assert_eq!(rig.vault.records(), ["kem:mac-push:2"]);
}

/// The first key doesn't wait for Connected Devices, a phone or the daily pass.
#[tokio::test]
async fn a_computer_without_a_key_gets_one_after_the_start() {
    for submit_v3 in [None, Some(false), Some(true)] {
        let announced = Announced {
            vault_secrets: Some(true),
            submit_v3,
        };
        let rig = rig("push-keys-start", announced, vec![]);
        rig.auth.tend_sender_keys(&Paired::all(&[]), 1).await;
        rig.auth.tend_sender_keys(&Paired::all(&[]), 2).await;
        assert_eq!(rig.vault.records(), ["kem:mac-push:2"], "{submit_v3:?}");
        assert_eq!(rig.vault.count("next"), 1, "{submit_v3:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_about_the_next_key_makes_exactly_one() {
    // Without an older key a second request would make a second key.
    let rig = rig("push-keys-lost-first", BOTH, vec![]);
    *rig.vault.next.lock().unwrap() = Next::AnswerLost;
    let reply = rig.keys().await.unwrap();
    assert_eq!(reply["keys"][0]["keyId"], second_key().id());
    rig.keys().await.unwrap();
    assert_eq!(rig.vault.count("next"), 1);
    assert_eq!(rig.vault.records(), ["kem:mac-push:2"]);

    // With an older key: the pass takes the newest key from the list.
    let rig = super::rig("push-keys-lost-next", BOTH, vec![first_key()]);
    *rig.vault.next.lock().unwrap() = Next::AnswerLost;
    let now = RECORDED_AT;
    for tick in 0..3 {
        rig.auth
            .tend_sender_keys(&Paired::incomplete(), now + tick * DAY)
            .await;
    }
    assert_eq!(rig.vault.count("next"), 1);
    assert_eq!(rig.vault.records(), ["kem:mac-push:2", "kem:mac-push:1"]);
}

/// The vault may still be working when the answer is given up on. Then the list
/// is empty for a while longer, and that isn't a reason to ask for another key.
#[tokio::test(start_paused = true)]
async fn a_first_key_that_comes_late_is_not_asked_for_twice() {
    let rig = rig("push-keys-late", BOTH, vec![]);
    *rig.vault.next.lock().unwrap() = Next::Slow;
    assert_eq!(rig.keys().await.unwrap_err().code, SENDER_KEYS_UNAVAILABLE);
    assert_eq!(rig.keys().await.unwrap_err().code, SENDER_KEYS_UNAVAILABLE);
    assert_eq!(rig.vault.count("next"), 1);
    rig.vault.make();
    assert_eq!(
        rig.keys().await.unwrap()["keys"].as_array().unwrap().len(),
        1
    );
    tokio::time::advance(Duration::from_secs(3600)).await;
    rig.keys().await.unwrap();
    assert_eq!(rig.vault.count("next"), 1);

    // A request that never reached the vault is made again later.
    let rig = super::rig("push-keys-never", BOTH, vec![]);
    *rig.vault.next.lock().unwrap() = Next::Slow;
    rig.keys().await.unwrap_err();
    *rig.vault.next.lock().unwrap() = Next::Answered;
    tokio::time::advance(Duration::from_secs(61)).await;
    rig.keys().await.unwrap();
    assert_eq!(rig.vault.records(), ["kem:mac-push:2"]);
}

/// One pass, as the calls that change something.
async fn pass(rig: &Rig, paired: &Paired, now: i64) -> Vec<String> {
    rig.auth.tend_sender_keys(paired, now).await;
    let mut calls = rig.vault.call_names();
    calls.retain(|call| call != "list");
    calls
}

#[tokio::test]
async fn the_next_key_is_made_when_the_newest_has_no_secret_or_is_a_year_old() {
    let year = 365 * DAY;
    let with_secret = |record: &str, private, at| LabKey::new(record, private, Some(0xc1), at);
    for (keys, announced, age, expected) in [
        // The key of today's computers has no secret and is replaced at once.
        (vec![first_key()], BOTH, 0, vec!["next"]),
        // Not before Connected Devices takes version 3.
        (
            vec![first_key()],
            Announced {
                submit_v3: Some(false),
                ..BOTH
            },
            0,
            vec![],
        ),
        (
            vec![first_key()],
            Announced {
                submit_v3: None,
                ..BOTH
            },
            0,
            vec![],
        ),
        (
            vec![with_secret("kem:mac-push:1", 0x31, 0)],
            BOTH,
            year,
            vec![],
        ),
        (
            vec![with_secret("kem:mac-push:1", 0x31, 0)],
            BOTH,
            year + 1,
            vec!["next"],
        ),
        // The vault never holds three.
        (
            vec![with_secret("kem:mac-push:1", 0x31, 0), {
                let mut older = first_key();
                older.record = "kem:mac-push:0".into();
                older
            }],
            BOTH,
            year + 1,
            vec!["retire kem:mac-push:0", "next"],
        ),
        // A key that seems to come from the future is just new.
        (
            vec![with_secret("kem:mac-push:1", 0x31, 5 * year)],
            BOTH,
            0,
            vec![],
        ),
    ] {
        let rig = rig("push-keys-year", announced, keys);
        let records = rig.vault.records();
        // No phone acknowledged anything, so nothing is retired early.
        let calls = pass(&rig, &Paired::all(&[PHONE]), age).await;
        assert_eq!(calls, expected, "{records:?} at {age}");
        assert!(rig.vault.records().len() <= 2);
    }
}

#[tokio::test]
async fn the_older_key_is_retired_only_when_every_paired_phone_moved() {
    let retired = vec!["retire kem:mac-push:1".to_owned()];
    // The newest key is as old as `days`; the second phone holds the newest key
    // or not.
    for (paired, moved, days, expected) in [
        (
            Paired::all(&[PHONE, OTHER_PHONE]),
            true,
            30,
            retired.clone(),
        ),
        (Paired::all(&[PHONE, OTHER_PHONE]), true, 29, vec![]),
        (Paired::all(&[PHONE, OTHER_PHONE]), false, 30, vec![]),
        (Paired::incomplete(), true, 30, vec![]),
        // A phone that isn't paired any more doesn't hold the key back.
        (Paired::all(&[PHONE]), false, 30, retired.clone()),
        (Paired::all(&[PHONE]), false, 364, retired.clone()),
    ] {
        let rig = rig("push-keys-retire", BOTH, vec![second_key(), first_key()]);
        rig.hold(PHONE, &[&second_key(), &first_key()]).await;
        let other = if moved { second_key() } else { first_key() };
        rig.hold(OTHER_PHONE, &[&other]).await;
        let calls = pass(&rig, &paired, RECORDED_AT + days * DAY).await;
        assert_eq!(calls, expected, "{:?} {moved} {days}", paired.0);
        if days < 30 {
            assert_eq!(paired.1.load(SeqCst), 0, "the list isn't needed yet");
        }
    }
}

/// A key the vault calls the newest stays, and nothing else follows.
#[tokio::test]
async fn a_key_in_use_stays() {
    let rig = rig("push-keys-in-use", BOTH, vec![second_key(), first_key()]);
    rig.hold(PHONE, &[&second_key(), &first_key()]).await;
    // Between the list and the call another program removed the newest key.
    let older = first_key();
    let key = PushSenderKey {
        credential_id: older.record.clone(),
        key_id: older.id(),
        public_key_hex: hex(&older.public),
        has_secret: false,
        created_at_ms: older.created_at_ms,
    };
    rig.vault.keys.lock().unwrap().remove(0);
    assert!(!rig.auth.retire(&key).await);
    assert_eq!(rig.vault.records(), ["kem:mac-push:1"]);
    assert_eq!(rig.vault.call_names(), ["retire kem:mac-push:1"]);
}

#[tokio::test]
async fn one_pass_runs_after_the_start_and_then_one_a_day() {
    let rig = rig("push-keys-daily", BOTH, vec![second_key(), first_key()]);
    rig.hold(PHONE, &[&first_key()]).await;
    let paired = Paired::all(&[PHONE]);
    let start = RECORDED_AT + 40 * DAY;
    let passes = |at: i64| {
        let (rig, paired) = (&rig, &paired);
        async move {
            rig.auth.tend_sender_keys(paired, at).await;
            paired.1.swap(0, SeqCst)
        }
    };
    assert_eq!(passes(start).await, 1);
    assert_eq!(passes(start + 1).await, 0);
    assert_eq!(passes(start + DAY - 1).await, 0);
    assert_eq!(passes(start + DAY).await, 1);
    assert_eq!(passes(start + DAY + 1).await, 0);

    // A pass that couldn't read the keys isn't the day's pass.
    rig.vault.list_down.store(true, SeqCst);
    assert_eq!(passes(start + 2 * DAY).await, 0);
    rig.vault.take_calls();
    assert_eq!(passes(start + 2 * DAY + 1).await, 0);
    assert!(rig.vault.take_calls().is_empty(), "it isn't tried at once");
    rig.vault.list_down.store(false, SeqCst);
    assert_eq!(passes(start + 2 * DAY + DAY / 24).await, 1);
}
