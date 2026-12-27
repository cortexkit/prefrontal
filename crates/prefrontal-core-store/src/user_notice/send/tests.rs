use super::*;
use std::sync::{Arc, Barrier};

fn store() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("user-notice-send");
    let descriptor = crate::dev_descriptor(
        "user-notice-send",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

fn sender() -> UserNoticeSender<'static> {
    UserNoticeSender {
        kind: "agent",
        id: "head-a",
        subject_agent_id: Some("head-a"),
    }
}

fn content(key: Option<&str>, severity: &str) -> UserNoticeContent {
    UserNoticeContent {
        words_json: None,
        title: "test title".into(),
        body: None,
        attachments: None,
        severity: severity.into(),
        key: key.map(str::to_owned),
    }
}

fn send(
    store: &AlfonsoCoreStore,
    key: Option<&str>,
    severity: &str,
    now: i64,
) -> UserNoticeSendReply {
    store
        .send_user_notice(&sender(), None, || Ok(content(key, severity)), || now)
        .unwrap()
        .unwrap()
}

fn count(store: &AlfonsoCoreStore, table: &str) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
        })
        .unwrap()
}

#[test]
fn refresh_replaces_the_english_and_words_as_a_unit_even_when_words_are_removed() {
    use crate::user_notice::own::{FonsoNeedsSpendingCheck, OwnNotice, Thing};
    let (_scratch, store) = store();
    let sender = UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: Some("head-a"),
    };
    let send = |now, content| {
        store
            .send_user_notice(&sender, None, || Ok(content), || now)
            .unwrap()
            .unwrap()
            .id
    };
    let typed = |name| {
        let mut content = FonsoNeedsSpendingCheck(Thing::new("head-a", name)).content();
        content.key = Some("same".into());
        content
    };
    let id = send(10, typed("Mara"));
    assert_eq!(id, send(20, typed("Sable")));
    let row = store.get_user_notice(id).unwrap().unwrap();
    assert_eq!(row.title, "Sable waits for a new check of the cost.");
    assert!(row.body.as_deref().unwrap().contains("Write to Sable"));
    assert_eq!(
        row.person_words().unwrap()["title"]["values"]["fonso"]["name"],
        "Sable"
    );
    assert!(serde_json::to_value(row)
        .unwrap()
        .get("words_json")
        .is_none());
    assert_eq!(id, send(30, content(Some("same"), "attention")));
    let row = store.get_user_notice(id).unwrap().unwrap();
    assert_eq!(row.title, "test title");
    assert_eq!(row.body, None);
    assert_eq!(row.words_json, None);
}

#[test]
fn say_retraction_is_committed_with_its_resolution() {
    let (_scratch, store) = store();
    let sent = send(&store, Some("release"), "urgent", 100);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER fail_say_retraction BEFORE INSERT ON say_retraction
         BEGIN SELECT RAISE(ABORT, 'retraction unavailable'); END;",
            )
        })
        .unwrap();
    assert!(store
        .resolve_say_notice("head-a", "release", "done", "Cleared", 200, 3_200)
        .is_err());
    let notice = store.get_user_notice(sent.id).unwrap().unwrap();
    assert_eq!(notice.state, "unread");
    assert!(notice.resolved_at.is_none());
    assert!(store.due_say_retractions(i64::MAX, 10).unwrap().is_empty());

    store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_say_retraction"))
        .unwrap();
    store
        .resolve_say_notice("head-a", "release", "done", "Cleared", 200, 3_200)
        .unwrap();
    assert_eq!(
        store.get_user_notice(sent.id).unwrap().unwrap().resolved_at,
        Some(200)
    );
    assert!(store.due_say_retractions(3_199, 10).unwrap().is_empty());
    assert_eq!(
        store.due_say_retractions(3_200, 10).unwrap()[0].client_id,
        "done"
    );
}

#[test]
fn replacement_reopen_and_urgent_reservation() {
    let (_scratch, store) = store();
    let first = store
        .send_user_notice(
            &sender(),
            None,
            || {
                let mut input = content(Some("release:1"), "urgent");
                input.body = Some("body".into());
                input.attachments = Some("[]".into());
                Ok(input)
            },
            || 100,
        )
        .unwrap()
        .unwrap();
    assert_eq!(first.outcome, "created");
    let row = store.get_user_notice(first.id).unwrap().unwrap();
    assert_eq!(row.last_pushed_severity.as_deref(), Some("urgent"));
    assert_eq!(row.pushed_update_count, Some(1));
    for n in 1..10 {
        let updated = send(&store, Some("release:1"), "urgent", 100 + n);
        assert_eq!(updated.outcome, "updated");
        assert_eq!(updated.id, first.id);
    }
    let mut row = store.get_user_notice(first.id).unwrap().unwrap();
    assert_eq!(row.pushed_update_count, Some(1));
    assert_eq!(row.update_count, 10);
    assert_eq!(row.body, None);
    assert_eq!(row.attachments, None);
    assert_eq!(count(&store, "user_notice_send_charge"), 2);
    row.state = "read".into();
    row.read_at = Some(120);
    store.save_user_notice(&row).unwrap();
    send(&store, Some("release:1"), "info", 130);
    let row = store
        .list_user_notices_for_sender("agent", "head-a", 100)
        .unwrap()
        .remove(0);
    assert_eq!(row.state, "unread");
    assert_eq!(row.read_at, None);
    for mark in ["resolved", "dismissed", "expired"] {
        let mut row = store.get_user_notice(first.id).unwrap().unwrap();
        match mark {
            "resolved" => {
                row.state = "resolved".into();
                row.resolved_at = Some(140);
            }
            "dismissed" => {
                row.state = "dismissed".into();
                row.dismissed_at = Some(140);
            }
            _ => row.expired_at = Some(140),
        }
        row.resolution = Some("old resolution".into());
        store.save_user_notice(&row).unwrap();
        assert_eq!(
            send(&store, Some("release:1"), "urgent", 150).outcome,
            "reopened"
        );
        let row = store.get_user_notice(first.id).unwrap().unwrap();
        assert_eq!(row.state, "unread");
        assert_eq!(
            (row.resolved_at, row.dismissed_at, row.expired_at),
            (None, None, None)
        );
        assert_eq!(row.resolution, None);
        assert_eq!(row.pushed_update_count, Some(row.update_count));
    }
    assert_eq!(count(&store, "user_notice"), 1);
    let second = send(&store, Some("release:2"), "info", 200);
    assert_eq!(
        store
            .get_user_notice(second.id)
            .unwrap()
            .unwrap()
            .pushed_update_count,
        None
    );
    send(&store, Some("release:2"), "urgent", 201);
    assert_eq!(
        store
            .get_user_notice(second.id)
            .unwrap()
            .unwrap()
            .pushed_update_count,
        Some(2)
    );
}

#[test]
fn rolling_edges_key_reuse_and_downgraded_charges() {
    for (age, expected) in [(HOUR - 1, "urgent_hourly"), (HOUR, "none")] {
        let (_scratch, store) = store();
        for key in ["a", "b", "c"] {
            send(&store, Some(key), "urgent", 0);
        }
        assert_eq!(
            send(&store, Some("d"), "urgent", age).rate_limited,
            expected
        );
    }
    for (age, expected_count) in [(HOUR - 1, 2), (HOUR, 4)] {
        let (_scratch, store) = store();
        send(&store, Some("same"), "urgent", 0);
        send(&store, Some("same"), "urgent", age);
        assert_eq!(count(&store, "user_notice_send_charge"), expected_count);
    }
    for (age, expected) in [(DAY - 1, "daily"), (DAY, "none")] {
        let (_scratch, store) = store();
        for _ in 0..20 {
            send(&store, None, "info", 0);
        }
        assert_eq!(send(&store, None, "info", age).rate_limited, expected);
    }
    let (_scratch, store) = store();
    for (minute, key) in [(0, "a"), (1, "b"), (2, "c"), (3, "d")] {
        let reply = send(&store, Some(key), "urgent", minute * 60_000);
        assert_eq!(
            reply.rate_limited,
            if key == "d" { "urgent_hourly" } else { "none" }
        );
    }
    assert_eq!(
        send(&store, Some("e"), "urgent", HOUR + 30_000).rate_limited,
        "urgent_hourly"
    );
    let row = store
        .get_user_notice_by_key("agent", "head-a", "e")
        .unwrap()
        .unwrap();
    assert_eq!(row.rate_limit_mark, "urgent_hourly");
    assert_eq!(row.delivered_severity, "attention");
}

#[test]
fn independent_windows_keyless_and_limited_reuse() {
    let (_scratch, store) = store();
    for time in [0, 70 * 60_000, 140 * 60_000] {
        send(&store, Some("same"), "info", time);
    }
    for _ in 0..17 {
        assert_eq!(
            send(&store, None, "info", 141 * 60_000).rate_limited,
            "none"
        );
    }
    assert_eq!(
        send(&store, None, "urgent", 141 * 60_000).rate_limited,
        "daily"
    );
    assert_eq!(count(&store, "user_notice_send_charge"), 22);

    let (_scratch, store) = self::store();
    send(&store, Some("was-info"), "info", 0);
    for _ in 0..3 {
        send(&store, None, "urgent", 1);
    }
    assert_eq!(
        send(&store, Some("was-info"), "urgent", 2).rate_limited,
        "urgent_hourly"
    );
    assert_eq!(
        send(&store, Some("was-info"), "attention", 3).rate_limited,
        "none"
    );
    assert_eq!(count(&store, "user_notice_send_charge"), 8);
    for _ in 0..16 {
        send(&store, None, "info", 4);
    }
    assert_eq!(
        send(&store, Some("daily"), "urgent", 5).rate_limited,
        "daily"
    );
    let repeated = send(&store, Some("daily"), "attention", 6);
    assert_eq!(repeated.delivered_severity, "info");
    assert_eq!(repeated.rate_limited, "daily");
}

#[test]
fn replay_keeps_first_reply_and_refusal_stores_no_claim() {
    let (scratch, store) = store();
    let first = store
        .send_user_notice(
            &sender(),
            Some("request"),
            || Ok(content(Some("key"), "urgent")),
            || 0,
        )
        .unwrap()
        .unwrap();
    send(&store, Some("key"), "info", 1);
    let replay = store
        .send_user_notice(
            &sender(),
            Some("request"),
            || panic!("replay must precede validation"),
            || panic!("no new timestamp"),
        )
        .unwrap()
        .unwrap();
    assert_eq!(replay, first);
    assert_eq!(count(&store, "user_notice"), 1);
    assert_eq!(count(&store, "user_notice_send_charge"), 2);
    assert_eq!(
        store
            .send_user_notice(
                &sender(),
                Some("refused"),
                || Err("notice.title_invalid"),
                || 2
            )
            .unwrap(),
        Err("notice.title_invalid")
    );
    assert_eq!(count(&store, "user_notice_client_reply"), 1);
    let accepted = store
        .send_user_notice(
            &sender(),
            Some("refused"),
            || Ok(content(None, "info")),
            || 3,
        )
        .unwrap()
        .unwrap();
    assert_ne!(accepted.id, first.id);
    drop(store);
    let descriptor = crate::dev_descriptor(
        "user-notice-send",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let replay = store
        .send_user_notice(
            &sender(),
            Some("request"),
            || panic!("restarted replay validated content"),
            || 4,
        )
        .unwrap()
        .unwrap();
    assert_eq!(replay, first);
}

#[test]
fn resolve_is_sender_scoped_and_repeat_is_noop() {
    let (_scratch, store) = store();
    let row = send(&store, Some("key"), "urgent", 0);
    let other = send(&store, Some("other"), "info", 1);
    assert!(store
        .resolve_user_notice(&sender(), Some("key"), Some(other.id), None, || 2)
        .unwrap()
        .is_none());
    let foreign = UserNoticeSender {
        id: "head-b",
        ..sender()
    };
    assert!(store
        .resolve_user_notice(&foreign, None, Some(row.id), None, || 2)
        .unwrap()
        .is_none());
    let first = store
        .resolve_user_notice(&sender(), Some("key"), None, Some("A"), || 2)
        .unwrap()
        .unwrap();
    assert_eq!(first.state, "resolved");
    assert_eq!(
        store
            .resolve_user_notice(&sender(), None, Some(row.id), Some("B"), || HOUR)
            .unwrap()
            .unwrap(),
        first
    );
    let mut saved = store.get_user_notice(row.id).unwrap().unwrap();
    assert_eq!(saved.resolved_at, Some(2));
    assert_eq!(saved.updated_at, 0);
    assert_eq!(saved.pushed_update_count, Some(1));
    saved.expired_at = Some(3);
    store.save_user_notice(&saved).unwrap();
    assert!(store
        .resolve_user_notice(&sender(), None, Some(row.id), None, || 4)
        .unwrap()
        .is_none());
    saved = store.get_user_notice(other.id).unwrap().unwrap();
    saved.state = "dismissed".into();
    saved.dismissed_at = Some(3);
    store.save_user_notice(&saved).unwrap();
    assert_eq!(
        store
            .resolve_user_notice(&sender(), None, Some(other.id), None, || 4)
            .unwrap()
            .unwrap()
            .state,
        "dismissed"
    );
}

#[test]
fn muted_urgent_reserves_nothing_and_system_writes_no_charges() {
    let (_scratch, store) = store();
    store.with_conn(|conn| conn.execute("INSERT INTO user_notice_mute(sender_kind,sender_id,scope,prefix) VALUES ('agent','head-a','prefix','host')", [])).unwrap();
    let muted = send(&store, Some("host:x"), "urgent", 0);
    assert_eq!(
        store
            .get_user_notice(muted.id)
            .unwrap()
            .unwrap()
            .pushed_update_count,
        None
    );
    let unmuted = send(&store, Some("hostname:x"), "urgent", 0);
    assert_eq!(
        store
            .get_user_notice(unmuted.id)
            .unwrap()
            .unwrap()
            .pushed_update_count,
        Some(1)
    );
    let system = UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: None,
    };
    for n in 0..25 {
        let reply = store
            .send_user_notice(
                &system,
                None,
                || Ok(content(Some(&format!("host:{n}")), "urgent")),
                || 0,
            )
            .unwrap()
            .unwrap();
        assert_eq!(reply.delivered_severity, "urgent");
    }
    assert_eq!(count(&store, "user_notice_send_charge"), 4);
}

#[test]
fn concurrent_sends_serialize_limits_and_client_claims() {
    let (_scratch, store) = store();
    for key in ["a", "b"] {
        send(&store, Some(key), "urgent", 0);
    }
    // The database lease rejects a second store with its own writer connection.
    // Concurrent core calls share the one store that owns that lease.
    let store = Arc::new(store);
    let stores = [store.clone(), store];
    let barrier = Arc::new(Barrier::new(2));
    let threads: Vec<_> = stores
        .iter()
        .enumerate()
        .map(|(n, store)| {
            let store = store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                send(&store, Some(&format!("concurrent:{n}")), "urgent", 1)
            })
        })
        .collect();
    let replies: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(
        replies
            .iter()
            .filter(|reply| reply.rate_limited == "urgent_hourly")
            .count(),
        1
    );
    let threads: Vec<_> = stores
        .iter()
        .map(|store| {
            let store = store.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                store
                    .send_user_notice(
                        &sender(),
                        Some("concurrent"),
                        || Ok(content(None, "info")),
                        || 2,
                    )
                    .unwrap()
                    .unwrap()
            })
        })
        .collect();
    let replies: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(replies[0], replies[1]);
    assert_eq!(count(&stores[0], "user_notice"), 5);
    assert_eq!(count(&stores[0], "user_notice_client_reply"), 1);
}
