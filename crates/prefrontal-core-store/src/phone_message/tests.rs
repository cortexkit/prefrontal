use super::*;
use crate::{dev_descriptor, open_migrated_for_tests};
use prefrontal_core::effects::store::EffectStore;
use serde_json::json;

fn insert_phone_message(store: &AlfonsoCoreStore, session: &str, id: &str, effect: &str, now: i64) {
    store.with_conn(|conn| conn.execute(
        "INSERT INTO phone_message(session, client_message_id, content_digest, effect_id, outcome_json, created_at)
         VALUES(?1, ?2, 'digest', ?3, '{}', ?4)",
        params![session, id, effect, now],
    )).unwrap();
}

fn seed_phone_message(
    store: &AlfonsoCoreStore,
    session: &str,
    id: &str,
    effect: &str,
    text: &str,
    now: i64,
) {
    insert_phone_message(store, session, id, effect, now);
    let payload = json!({"parts":[{"type":"text","text":text}]}).to_string();
    record_phone_inbox_item(store, session, id, effect, &payload, now);
}

fn record_phone_inbox_item(
    store: &AlfonsoCoreStore,
    session: &str,
    id: &str,
    effect: &str,
    payload: &str,
    now: i64,
) {
    let outcome = store
        .with_conn(|conn| {
            crate::inbox::record_user_message_conn(conn, effect, Some(id), session, payload, now)
        })
        .unwrap();
    assert!(matches!(
        outcome,
        crate::inbox::CoreNoticeOutcome::Inserted { .. }
    ));
}

fn phone_message_exists(store: &AlfonsoCoreStore, session: &str, id: &str) -> bool {
    store
        .with_read(|conn| {
            conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM phone_message WHERE session=?1 AND client_message_id=?2)",
        params![session, id], |row| row.get(0),
    )
        })
        .unwrap()
}

#[test]
fn phone_retention_resumes_after_spending_its_write_budget() {
    let scratch = crate::ScratchDir::new("phone-retention-partial");
    let store = open_migrated_for_tests(&dev_descriptor(
        "phone-retention-partial",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let now = PHONE_MESSAGE_RETENTION_MS + 10;
    for (id, created) in [("oldest", 1), ("older", 2), ("boundary", 10)] {
        insert_phone_message(&store, "session", id, id, created);
    }
    assert_eq!(
        store
            .prune_phone_messages_with_budget(now, Duration::ZERO)
            .unwrap(),
        1
    );
    assert!(!phone_message_exists(&store, "session", "oldest"));
    assert!(phone_message_exists(&store, "session", "older"));
    assert_eq!(
        store
            .prune_phone_messages_with_budget(now, Duration::ZERO)
            .unwrap(),
        1
    );
    assert!(!phone_message_exists(&store, "session", "older"));
    assert!(phone_message_exists(&store, "session", "boundary"));
    let writers = store.writer_access_call_count();
    assert_eq!(
        store
            .prune_phone_messages_with_budget(now, Duration::ZERO)
            .unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count(), writers);
}

fn legacy_input(effect: &str) -> prefrontal_core::effects::types::RecordIntentInput {
    prefrontal_core::effects::types::RecordIntentInput {
        effect_id: effect.into(),
        task_id: None,
        effect_type: "prompt_session".into(),
        target_session: Some("session".into()),
        owner_provider: "provider".into(),
        intent_epoch: 0,
        transport: Some("remote".into()),
        payload_json: json!({"parts":[{"type":"text","text":"hello"}]}).to_string(),
        reconcile_deadline: None,
    }
}

/// Freeze the exact transcript text in a store-only attempt. The module tests
/// separately cover the renderer and real head-effect request shape.
fn freeze_message(store: &AlfonsoCoreStore, effect: &str, text: &str, now: i64) {
    use crate::inbox::*;
    let item = store
        .inbox_core_item_by_source("user_message", "key", effect)
        .unwrap()
        .unwrap();
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "test".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap()
    else {
        panic!("claim refused")
    };
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claim.attempt.attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id: item.item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false
                }],
                bytes: text.as_bytes().to_vec(),
                bytes_hash: "test-hash".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store
        .inbox_mark_sending(&claim.attempt.attempt_id, now)
        .unwrap());
}

fn path(label: &str) -> std::path::PathBuf {
    crate::scratch_root().join(format!(
        "phone-message-{label}-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

#[test]
fn phone_message_prune_seeks_both_receipt_identity_indexes() {
    let store = open_migrated_for_tests(&dev_descriptor(
        "phone-prune-plan",
        path("prune-plan").to_string_lossy(),
    ))
    .unwrap();
    let plan = store
        .with_read(|conn| {
            conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                phone_retention_candidates_sql()
            ))?
            .query_map([100], |row| row.get::<_, String>(3))?
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
        .join("\n");
    for seek in [
        "SEARCH i USING INDEX inbox_user_message_key (<expr>=?)",
        "SEARCH i USING INDEX inbox_user_message_identity (<expr>=? AND <expr>=?)",
    ] {
        assert!(plan.contains(seek), "missing {seek}:\n{plan}");
    }
    assert!(
        !plan.contains("inbox_item_sender") && !plan.contains("SCAN i"),
        "receipt protection must not scan user messages:\n{plan}"
    );
    assert!(plan.contains("COVERING INDEX inbox_receipt_item (item_id=?)"));
}

#[test]
fn phone_message_prune_keeps_receipt_owned_key_or_session_and_client_id() {
    for (session, client, effect, source) in [
        (
            "session",
            "uuid",
            "effect",
            json!({"key":"effect", "session":"other", "client_message_id":"other"}),
        ),
        (
            "session",
            "uuid",
            "effect",
            json!({"key":"other", "session":"session", "client_message_id":"uuid"}),
        ),
        ("session", "uuid", "1", json!({"key":1})),
        ("session", "uuid", "1", json!({"key":true})),
        (
            "2",
            "3",
            "effect",
            json!({"session":2, "client_message_id":3}),
        ),
    ] {
        let store = open_migrated_for_tests(&dev_descriptor(
            "phone-prune-owned",
            path("prune-owned").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("phone-head", "opencode", session)
            .unwrap();
        seed_phone_message(&store, session, client, effect, "hello", 100);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE inbox_item SET source_json=?1 WHERE family='user_message'",
                    [source.to_string()],
                )
            })
            .unwrap();
        assert_eq!(
            store
                .prune_phone_messages(101 + PHONE_MESSAGE_RETENTION_MS)
                .unwrap(),
            0,
            "receipt owner: {source}"
        );
        assert!(phone_message_exists(&store, session, client));
    }
}

#[test]
fn phone_message_prune_removes_old_messages_without_a_matching_user_receipt() {
    for (principal, delegated_source, source, keep_receipt) in [
        ("user", "user_message", json!({"key":"effect"}), false),
        (
            "user",
            "user_message",
            json!({"key":"other", "session":"other", "client_message_id":"uuid"}),
            true,
        ),
        (
            "user",
            "user_message",
            json!({"session":"session", "client_message_id":"other"}),
            true,
        ),
        ("core", "user_message", json!({"key":"effect"}), true),
        ("user", "other", json!({"key":"effect"}), true),
    ] {
        let store = open_migrated_for_tests(&dev_descriptor(
            "phone-prune-unowned",
            path("prune-unowned").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("phone-head", "opencode", "session")
            .unwrap();
        seed_phone_message(&store, "session", "uuid", "effect", "hello", 100);
        store
            .with_conn(|conn| {
                if !keep_receipt {
                    conn.execute("DELETE FROM inbox_receipt", [])?;
                }
                conn.execute(
                    "UPDATE inbox_item SET principal=?1, delegated_source=?2, source_json=?3
                     WHERE family='user_message'",
                    params![principal, delegated_source, source.to_string()],
                )
            })
            .unwrap();
        assert_eq!(
            store
                .prune_phone_messages(100 + PHONE_MESSAGE_RETENTION_MS)
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .prune_phone_messages(101 + PHONE_MESSAGE_RETENTION_MS)
                .unwrap(),
            1,
            "not an owner: {principal}/{delegated_source} {source}, receipt={keep_receipt}"
        );
        assert!(!phone_message_exists(&store, "session", "uuid"));
    }
}

#[test]
fn phone_message_retention_keeps_the_48_hour_boundary_and_the_inbox_acceptance_lifetime() {
    let path = path("prune");
    let store =
        open_migrated_for_tests(&dev_descriptor("phone-prune", path.to_string_lossy())).unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    seed_phone_message(&store, "session", "uuid", "effect", "hello", 100);
    freeze_message(&store, "effect", "hello", 100);
    let item = store
        .inbox_core_item_by_source("user_message", "key", "effect")
        .unwrap()
        .unwrap();
    store
        .inbox_receipt(
            item.attempt_id.as_deref().unwrap(),
            &crate::inbox::ReceiptOutcome::Landed,
            101,
        )
        .unwrap();
    assert_eq!(
        store
            .prune_phone_messages(100 + PHONE_MESSAGE_RETENTION_MS)
            .unwrap(),
        0
    );
    // The phone's digest and replay receipt must not disappear before the
    // inbox's own acceptance receipt, even after the legacy 48-hour window.
    assert_eq!(
        store
            .prune_phone_messages(101 + PHONE_MESSAGE_RETENTION_MS)
            .unwrap(),
        0
    );
    assert!(phone_message_exists(&store, "session", "uuid"));
    let after_receipt = 101 + crate::inbox::INBOX_RECEIPT_RETENTION_MS;
    assert_eq!(store.prune_inbox_receipts(after_receipt).unwrap(), 1);
    assert_eq!(store.prune_phone_messages(after_receipt).unwrap(), 1);
    assert!(!phone_message_exists(&store, "session", "uuid"));
}

#[test]
fn confirmed_harness_landing_maps_only_the_phone_effect_and_survives_reopen() {
    let path = path("landing");
    let descriptor = dev_descriptor("phone-landing", path.to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    insert_phone_message(&store, "session", "uuid", "phone", 1);
    store.record_intent(&legacy_input("phone"), 1).unwrap();
    store.record_intent(&legacy_input("wake"), 1).unwrap();
    for (effect, message, origin) in [
        ("phone", "phone-turn", "person"),
        ("wake", "wake-turn", "system_notice"),
    ] {
        let callback = serde_json::from_value(json!({"sequence":1,"recipient":{"recipient":"core","effect_id":effect},"resolution":false,
            "receipt":{"request":{"delivery_id":effect,"session":"session","class":"steer","origin":origin,"text":"hello","caller":{"caller":"core"},"hold_limit":null},
            "state":{"state":"landed","via":"native","evidence":{"evidence":"host_history","message_id":message}},"accepted_at":1,"hold_deadline":2,"updated_at":2}})).unwrap();
        store.settle_harness_delivery(callback, 2).unwrap();
    }
    drop(store);
    let store = AlfonsoCoreStore::open(&descriptor).unwrap();
    assert_eq!(
        store.phone_message_turn_ids("session").unwrap(),
        [("phone-turn".to_owned(), "uuid".to_owned())].into()
    );
    assert!(store
        .phone_message_turn_ids("other-session")
        .unwrap()
        .is_empty());
}

#[test]
fn pending_phone_messages_link_to_ordered_host_turns_and_persist() {
    use super::PhoneMessageTranscriptTurn;

    let path = path("transcript-link");
    let descriptor = dev_descriptor("phone-transcript-link", path.to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    for (id, effect, created_at) in [
        ("phone-one", "effect-one", 1_000),
        ("phone-two", "effect-two", 1_001),
    ] {
        seed_phone_message(&store, "session", id, effect, "hello", created_at);
        freeze_message(&store, effect, "hello", created_at);
    }

    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript(
                "session",
                &[
                    PhoneMessageTranscriptTurn {
                        message_id: "host-two".into(),
                        created_at_ms: 1_003,
                        ordinal: Some(2),
                        text: "hello".into(),
                    },
                    PhoneMessageTranscriptTurn {
                        message_id: "host-one".into(),
                        created_at_ms: 1_002,
                        ordinal: Some(1),
                        text: "hello".into(),
                    },
                ],
            )
            .unwrap(),
        2
    );
    assert_eq!(
        store.phone_message_turn_ids("session").unwrap(),
        [
            ("host-one".to_owned(), "phone-one".to_owned()),
            ("host-two".to_owned(), "phone-two".to_owned()),
        ]
        .into()
    );
    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript(
                "session",
                &[PhoneMessageTranscriptTurn {
                    message_id: "host-one".into(),
                    created_at_ms: 1_002,
                    ordinal: Some(1),
                    text: "hello".into(),
                }],
            )
            .unwrap(),
        0
    );
    drop(store);

    let reopened = AlfonsoCoreStore::open(&descriptor).unwrap();
    assert_eq!(
        reopened.phone_message_turn_ids("session").unwrap(),
        [
            ("host-one".to_owned(), "phone-one".to_owned()),
            ("host-two".to_owned(), "phone-two".to_owned()),
        ]
        .into()
    );
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn photo_only_phone_message_never_links_to_an_empty_text_turn() {
    use super::PhoneMessageTranscriptTurn;

    let path = path("photo-only-transcript-link");
    let descriptor = dev_descriptor("phone-photo-only-transcript-link", path.to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    insert_phone_message(&store, "session", "phone-photo", "effect-photo", 1_000);
    let payload = json!({"parts":[
        {"type":"text","text":""},
        {"type":"file","mime":"image/jpeg","url":"attachment://photo"}
    ]})
    .to_string();
    record_phone_inbox_item(
        &store,
        "session",
        "phone-photo",
        "effect-photo",
        &payload,
        1_000,
    );

    // A photo sent from the desktop lands as another empty-text user turn.
    freeze_message(&store, "effect-photo", "", 1_001);
    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript(
                "session",
                &[PhoneMessageTranscriptTurn {
                    message_id: "desktop-photo".into(),
                    created_at_ms: 1_002,
                    ordinal: Some(1),
                    text: String::new(),
                }],
            )
            .unwrap(),
        0
    );
    assert!(store.phone_message_turn_ids("session").unwrap().is_empty());
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn transcript_read_without_pending_phone_messages_skips_write_transaction() {
    use super::PhoneMessageTranscriptTurn;

    let path = path("no-pending-transcript-link");
    let descriptor = dev_descriptor("phone-no-pending-transcript-link", path.to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    let turn = PhoneMessageTranscriptTurn {
        message_id: "host-turn".into(),
        created_at_ms: 1_000,
        ordinal: Some(1),
        text: "hello".into(),
    };
    let transactions_before = super::phone_message_link_write_transaction_count();

    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript("session", &[turn])
            .unwrap(),
        0
    );

    assert_eq!(
        super::phone_message_link_write_transaction_count(),
        transactions_before,
        "a transcript read with no pending phone messages must not open a write transaction"
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn pending_phone_lookup_seeks_the_source_key_index() {
    let path = path("transcript-link-plan");
    let store = open_migrated_for_tests(&dev_descriptor("phone-link-plan", path.to_string_lossy()))
        .unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    // Numeric-looking effect IDs must still be serialized as JSON strings.
    seed_phone_message(&store, "session", "phone", "123", "hello", 1_000);
    freeze_message(&store, "123", "hello", 1_001);
    store
        .with_read(|conn| {
            let key_type: String = conn.query_row(
                "SELECT json_type(source_json,'$.key') FROM inbox_item WHERE family='user_message'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(key_type, "text");
            let plan = conn
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    phone_message_link_state_sql()
                ))?
                .query_map(["session"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                plan.iter()
                    .any(|step| step.contains("SEARCH i USING INDEX inbox_item_source_key")),
                "{plan:?}"
            );
            assert!(!plan.iter().any(|step| step.contains("SCAN i")), "{plan:?}");
            let (pending, _) = phone_message_link_state(conn, "session")?;
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].text.as_deref(), Some("hello"));
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn stale_phone_links_expire_once_without_losing_replay_or_explicit_receipts() {
    let path = path("transcript-link-expiry");
    let store =
        open_migrated_for_tests(&dev_descriptor("phone-link-expiry", path.to_string_lossy()))
            .unwrap();
    let now = 1_000 + PHONE_MESSAGE_LINK_TTL_MS;
    let _clock = crate::InjectedClock::set(now);
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    for (id, created_at) in [("stale", 999), ("boundary", 1_000), ("visible", 998)] {
        seed_phone_message(&store, "session", id, id, id, created_at);
        freeze_message(&store, id, id, created_at);
    }
    let visible = PhoneMessageTranscriptTurn {
        message_id: "host-visible".into(),
        created_at_ms: 1_001,
        ordinal: Some(1),
        text: "visible".into(),
    };
    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript("session", &[visible])
            .unwrap(),
        1
    );
    store.with_read(|conn| {
        let expired: Vec<String> = conn.prepare("SELECT client_message_id FROM phone_message WHERE transcript_link_expired_at_ms IS NOT NULL")?
            .query_map([], |row| row.get(0))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(expired, ["stale"]);
        let (pending, _) = phone_message_link_state(conn, "session")?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].client_message_id, "boundary");
        Ok(())
    }).unwrap();
    assert!(phone_message_exists(&store, "session", "stale"));
    let before = phone_message_link_write_transaction_count();
    let later = PhoneMessageTranscriptTurn {
        message_id: "later-repeated-text".into(),
        created_at_ms: now,
        ordinal: Some(2),
        text: "stale".into(),
    };
    assert_eq!(
        store
            .link_pending_phone_messages_to_transcript("session", &[later])
            .unwrap(),
        0
    );
    assert_eq!(phone_message_link_write_transaction_count(), before);
    store
        .with_conn(|conn| record_landing(conn, "stale", "explicit-host"))
        .unwrap();
    assert_eq!(
        store
            .phone_message_turn_ids("session")
            .unwrap()
            .get("explicit-host")
            .map(String::as_str),
        Some("stale")
    );
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM phone_message", [], |row| row
                    .get::<_, i64>(0))?,
                3
            );
            record_landing(conn, "boundary", "landed-host")
        })
        .unwrap();
    assert_eq!(
        store
            .phone_message_turn_ids("session")
            .unwrap()
            .get("landed-host")
            .map(String::as_str),
        Some("boundary")
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn phone_link_writer_revalidates_only_selected_pairs_and_current_text_proof() {
    let path = path("transcript-link-candidates");
    let store = open_migrated_for_tests(&dev_descriptor(
        "phone-link-candidates",
        path.to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("phone-head", "opencode", "session")
        .unwrap();
    for id in ["selected", "cleared", "claimed", "confirmed"] {
        seed_phone_message(&store, "session", id, id, id, 1_000);
        freeze_message(&store, id, id, 1_001);
    }
    let turns =
        ["selected", "cleared", "claimed", "confirmed"].map(|id| PhoneMessageTranscriptTurn {
            message_id: format!("host-{id}"),
            created_at_ms: 1_002,
            ordinal: None,
            text: id.into(),
        });
    let (pending, linked) = store
        .with_read(|conn| phone_message_link_state(conn, "session"))
        .unwrap();
    let matches = matching_phone_message_turns(&pending, &linked, &turns);
    assert_eq!(matches.len(), 4);

    // Simulate changes between the read snapshot and acquisition of the writer.
    // An older, newly inserted row must not steal the already-selected turn.
    seed_phone_message(&store, "session", "new-older", "new-older", "selected", 999);
    freeze_message(&store, "new-older", "selected", 1_001);
    seed_phone_message(
        &store,
        "session",
        "new-owner",
        "new-owner",
        "new-owner",
        1_000,
    );
    store
        .with_conn(|conn| record_landing(conn, "new-owner", "host-claimed"))
        .unwrap();
    store
        .with_conn(|conn| record_landing(conn, "confirmed", "explicit-confirmed"))
        .unwrap();
    store.with_conn(|conn| {
        conn.execute("UPDATE inbox_attempt SET body_cleared=1 WHERE attempt_id=(SELECT attempt_id FROM inbox_item WHERE json_extract(source_json,'$.key')='cleared')", [])?;
        let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
        assert_eq!(apply_phone_message_links(&tx, "session", &matches, &[], &turns, 1_003)?, 1);
        tx.commit()
    }).unwrap();
    let ids = store.phone_message_turn_ids("session").unwrap();
    assert_eq!(
        ids.get("host-selected").map(String::as_str),
        Some("selected")
    );
    assert!(!ids.contains_key("host-cleared"));
    assert!(!ids.contains_key("host-confirmed"));
    assert_eq!(
        ids.get("explicit-confirmed").map(String::as_str),
        Some("confirmed")
    );
    assert_eq!(
        ids.get("host-claimed").map(String::as_str),
        Some("new-owner")
    );
    drop(store);
    std::fs::remove_file(path).unwrap();
}
