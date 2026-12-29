use super::*;

fn store() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("notice-push");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "notice-push",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn send(store: &AlfonsoCoreStore, sender: &str, key: &str, severity: &str, now: i64) -> i64 {
    store
        .send_user_notice(
            &UserNoticeSender {
                kind: "agent",
                id: sender,
                subject_agent_id: Some(sender),
            },
            None,
            || {
                Ok(UserNoticeContent {
                    words_json: None,
                    title: key.into(),
                    body: None,
                    attachments: None,
                    key: Some(key.into()),
                    severity: severity.into(),
                })
            },
            || now,
        )
        .unwrap()
        .unwrap()
        .id
}

#[test]
fn attention_hour_gate_inclusive_frozen_clock_and_current_membership() {
    let (_dir, store) = store();
    let first = send(&store, "a", "one", "attention", 100);
    let push = store
        .schedule_user_notice_attention(|| 100)
        .unwrap()
        .unwrap();
    assert!(!push.summary);
    assert_eq!(push.notices[0].id, first);
    let second = send(&store, "a", "two", "attention", 100);
    let third = send(&store, "b", "three", "attention", 101);
    assert!(store
        .schedule_user_notice_attention(|| 3_600_099)
        .unwrap()
        .is_none());
    let push = store
        .schedule_user_notice_attention(|| 3_600_100)
        .unwrap()
        .unwrap();
    assert!(push.summary);
    assert_eq!(
        push.notices.iter().map(|n| n.id).collect::<Vec<_>>(),
        vec![third, second]
    );
    assert_eq!(push.delivery_key, "notice-summary:2");
    assert!(store
        .schedule_user_notice_attention(|| 7_200_100)
        .unwrap()
        .is_none());
    let mut row = store.get_user_notice(second).unwrap().unwrap();
    row.state = "read".into();
    store.save_user_notice(&row).unwrap();
    let retry = store
        .user_notice_push_for_key(&push.delivery_key, 3_600_101)
        .unwrap()
        .unwrap();
    assert!(retry.summary);
    assert_eq!(retry.notices.len(), 1);
    assert_eq!(retry.notices[0].id, third);
    store.with_conn(|c| c.execute("INSERT INTO user_notice_mute(sender_kind,sender_id,scope) VALUES ('agent','b','sender')",[]).map(|_|())).unwrap();
    assert!(store
        .user_notice_push_for_key(&push.delivery_key, 3_600_102)
        .unwrap()
        .is_none());
}

#[test]
fn a_recent_single_attention_reservation_without_a_receipt_is_recovered() {
    let (_dir, store) = store();
    let id = send(&store, "a", "one", "attention", 100);
    let push = store
        .schedule_user_notice_attention(|| 100)
        .unwrap()
        .unwrap();
    assert!(!push.summary);
    // The scheduler committed the reservation, then its push never ran.
    let key = format!("notice-{id}:update:1");
    assert_eq!(push.delivery_key, key);
    assert!(store
        .missing_user_notice_push_keys(200)
        .unwrap()
        .contains(&key));
    assert!(!store
        .missing_user_notice_push_keys(100 + ATTENTION_RECOVERY_WINDOW_MS + 1)
        .unwrap()
        .contains(&key));
}

#[test]
fn attention_summary_members_are_not_recovered_as_single_notices() {
    let (_dir, store) = store();
    let first = send(&store, "a", "one", "attention", 100);
    let second = send(&store, "b", "two", "attention", 100);
    let push = store
        .schedule_user_notice_attention(|| 100)
        .unwrap()
        .unwrap();
    assert!(push.summary);
    let keys = |now| store.missing_user_notice_push_keys(now).unwrap();
    assert_eq!(keys(200), [push.delivery_key.clone()]);
    store
        .record_ask_push_delivery_with_key(
            &crate::AskPushDelivery {
                ask_id: "notice-summary".into(),
                device: "fp-a".into(),
                sent_at: 100,
                kind: "notice_summary".into(),
                apns_status: "200".into(),
                device_fingerprint: Some("fp-a".into()),
                device_name: None,
            },
            Some(&push.delivery_key),
        )
        .unwrap();
    store.prune_user_notice_summary_pushes(200).unwrap();
    for id in [first, second] {
        assert!(!keys(200).contains(&format!("notice-{id}:update:1")));
    }
}

#[test]
fn reopened_notice_leaves_its_old_summary_and_recovers_its_new_single() {
    let (_dir, store) = store();
    let first = send(&store, "a", "one", "attention", 100);
    let second = send(&store, "b", "two", "attention", 100);
    let summary = store
        .schedule_user_notice_attention(|| 100)
        .unwrap()
        .unwrap();
    store.transition_user_notice(first, true, 100).unwrap();
    assert_eq!(send(&store, "a", "one", "attention", 100), first);
    let retry = store
        .user_notice_push_for_key(&summary.delivery_key, 100)
        .unwrap()
        .unwrap();
    assert_eq!(
        retry.notices.iter().map(|n| n.id).collect::<Vec<_>>(),
        [second]
    );

    let now = 100 + ATTENTION_RECOVERY_WINDOW_MS;
    let record_summary_attempt = |status: &str, sent_at| {
        store
            .record_ask_push_delivery_with_key(
                &crate::AskPushDelivery {
                    ask_id: summary.record_id.clone(),
                    device: "fp-a".into(),
                    sent_at,
                    kind: "notice_summary".into(),
                    apns_status: status.into(),
                    device_fingerprint: Some("fp-a".into()),
                    device_name: None,
                },
                Some(&summary.delivery_key),
            )
            .unwrap();
    };
    record_summary_attempt("seal_unavailable:vault_unavailable", now);
    let single = store
        .schedule_user_notice_attention(|| now)
        .unwrap()
        .unwrap();
    assert!(!single.summary);
    assert_eq!(single.notices[0].id, first);
    assert_eq!(
        store.missing_user_notice_push_keys(now).unwrap(),
        [single.delivery_key.clone()]
    );
    store.prune_user_notice_summary_pushes(now).unwrap();
    assert!(store
        .user_notice_push_for_key(&summary.delivery_key, now)
        .unwrap()
        .is_some());
    record_summary_attempt("200", now + 1);
    store.prune_user_notice_summary_pushes(now + 1).unwrap();
    assert!(store
        .user_notice_push_for_key(&summary.delivery_key, now)
        .unwrap()
        .is_none());
    assert_eq!(
        store.missing_user_notice_push_keys(now).unwrap(),
        [single.delivery_key]
    );
}

#[test]
fn recovery_uses_the_receipt_for_the_reserved_notice_update_or_summary() {
    let (_dir, store) = store();
    let window = ATTENTION_RECOVERY_WINDOW_MS;
    let start = 100;
    let now = start + 2 * window;
    let attention = |time| {
        store
            .schedule_user_notice_attention(|| time)
            .unwrap()
            .unwrap()
    };
    let stale = send(&store, "a", "stale", "attention", start);
    assert_eq!(attention(start).notices[0].id, stale);
    let recent = send(&store, "a", "recent", "attention", start + window);
    let recent_push = attention(start + window);
    assert_eq!(recent_push.notices[0].id, recent);
    send(&store, "a", "summary-one", "attention", now);
    send(&store, "a", "summary-two", "attention", now);
    let summary = attention(now);
    assert!(summary.summary);
    let received = send(&store, "a", "received", "urgent", now);
    let missing = send(&store, "a", "missing", "urgent", now);
    let record_receipt = |id: &str, key: &str, kind: &str| {
        store
            .record_ask_push_delivery_with_key(
                &crate::AskPushDelivery {
                    ask_id: id.into(),
                    device: "desktop".into(),
                    sent_at: now,
                    kind: kind.into(),
                    apns_status: "200".into(),
                    device_fingerprint: None,
                    device_name: None,
                },
                Some(key),
            )
            .unwrap();
    };
    record_receipt(
        &format!("notice-{received}"),
        &format!("notice-{received}:update:1"),
        "notice",
    );
    record_receipt(
        &format!("notice-{missing}"),
        &format!("notice-{missing}:update:0"),
        "notice",
    );
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<128)
         INSERT INTO ask_push_delivery (ask_id,device,sent_at,kind,apns_status,delivery_key)
         SELECT 'ask-'||i,'desktop',100,'delivery','200','ask-'||i||':other' FROM n;",
            )
        })
        .unwrap();
    let mut expected = [
        format!("notice-{missing}:update:1"),
        recent_push.delivery_key,
        summary.delivery_key,
    ];
    expected.sort();
    assert_eq!(store.missing_user_notice_push_keys(now).unwrap(), expected);

    for key in expected {
        let retry = store.user_notice_push_for_key(&key, now).unwrap().unwrap();
        let kind = if retry.summary {
            "notice_summary"
        } else {
            "notice"
        };
        assert!(!store
            .user_notice_push_has_receipt(&retry.record_id, &key)
            .unwrap());
        record_receipt(&retry.record_id, &key, kind);
        assert!(store
            .user_notice_push_has_receipt(&retry.record_id, &key)
            .unwrap());
    }
    assert!(store.missing_user_notice_push_keys(now).unwrap().is_empty());
}

#[test]
fn minute_push_queries_seek_notice_deadlines_and_both_receipt_keys() {
    let (_dir, store) = store();
    store
        .with_read(|conn| {
            let plans = |sql: &str, values: &[i64]| -> rusqlite::Result<Vec<String>> {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(values), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect()
            };
            let missing = plans(MISSING_PUSH_SQL, &[200, 0])?;
            assert!(
                missing.iter().any(|line| line
                    .contains("SEARCH n USING INDEX user_notice_push_recovery")
                    && line.contains("<expr>>?")),
                "{missing:?}"
            );
            let prune = plans(PRUNE_SUMMARY_SQL, &[0])?;
            assert_eq!(
                prune
                    .iter()
                    .filter(|line| line
                        .contains("ask_push_delivery_by_key (ask_id=? AND delivery_key=?)"))
                    .count(),
                2,
                "{prune:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn an_urgent_alert_or_a_summary_without_a_receipt_rings_for_a_day_at_most() {
    let (_dir, store) = store();
    let urgent = send(&store, "a", "urgent", "urgent", 100);
    send(&store, "a", "one", "attention", 100);
    send(&store, "b", "two", "attention", 100);
    let summary = store
        .schedule_user_notice_attention(|| 100)
        .unwrap()
        .unwrap();
    assert!(summary.summary);
    let keys = |now| store.missing_user_notice_push_keys(now).unwrap();
    let day = 86_400_000;
    assert_eq!(
        keys(100 + day),
        [format!("notice-{urgent}:update:1"), summary.delivery_key]
    );
    assert!(keys(100 + day + 1).is_empty());

    // The Fonso writes again under the same key before anybody could be alerted.
    send(&store, "a", "urgent", "urgent", 200 + day);
    let news = format!("notice-{urgent}:update:1");
    assert_eq!(keys(200 + day), [news.clone()]);
    let push = store.user_notice_push_for_key(&news, 200 + day);
    assert_eq!(push.unwrap().unwrap().notices[0].update_count, 2);
}

#[test]
fn notice_retry_rebuilds_same_severity_and_settles_changes() {
    let (_dir, store) = store();
    let id = send(&store, "a", "one", "urgent", 0);
    let key = format!("notice-{id}:update:1");
    assert!(store
        .missing_user_notice_push_keys(0)
        .unwrap()
        .contains(&key));
    send(&store, "a", "one", "urgent", 1);
    let push = store.user_notice_push_for_key(&key, 1).unwrap().unwrap();
    assert_eq!(push.notices[0].update_count, 2);
    for severity in ["info", "attention"] {
        send(&store, "a", "one", severity, 2);
        assert!(store.user_notice_push_for_key(&key, 2).unwrap().is_none());
    }
    let second = send(&store, "b", "two", "attention", 3);
    let attention = store.schedule_user_notice_attention(|| 3).unwrap().unwrap();
    assert_eq!(attention.notices[0].id, second);
    send(&store, "b", "two", "urgent", 4);
    assert!(store
        .user_notice_push_for_key(&attention.delivery_key, 4)
        .unwrap()
        .is_none());
}

#[test]
fn scheduler_serializes_concurrent_passes_and_reads_inside_writer() {
    let (_dir, store) = store();
    let store = std::sync::Arc::new(store);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let t = {
        let store = store.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            store
                .schedule_user_notice_attention(|| {
                    barrier.wait();
                    1
                })
                .unwrap()
        })
    };
    barrier.wait();
    send(&store, "a", "one", "attention", 1);
    // Whether the send wins before or after the first commit, the next due pass
    // must cover it; a discovery snapshot taken outside the writer would lose it.
    let first = t.join().unwrap();
    let next = store.schedule_user_notice_attention(|| 3_600_001).unwrap();
    assert_eq!(
        usize::from(first.is_some()) + usize::from(next.is_some()),
        1
    );
}
