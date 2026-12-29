use super::*;

const DAY: i64 = 86_400_000;

fn store() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("user-notice-app");
    let descriptor = crate::dev_descriptor(
        "user-notice-app",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

fn add(
    store: &AlfonsoCoreStore,
    sender: &str,
    key: Option<&str>,
    severity: &str,
    now: i64,
) -> UserNotice {
    store
        .create_user_notice(&NewUserNotice {
            words_json: None,
            sender_kind: if sender == "system" {
                "system"
            } else {
                "agent"
            }
            .into(),
            sender_id: sender.into(),
            subject_agent_id: Some(sender.into()),
            key: key.map(str::to_owned),
            requested_severity: severity.into(),
            delivered_severity: severity.into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now,
        })
        .unwrap()
}

#[test]
fn app_pages_clamp_and_repeat_all_active_mutes() {
    let (_scratch, store) = store();
    let old = add(&store, "gone", Some("host:x"), "info", 1);
    let mute = store
        .mute_user_notice(old.id, "sender", "forever", 1)
        .unwrap();
    store
        .with_conn(|c| c.execute("DELETE FROM user_notice WHERE id=?1", [old.id]))
        .unwrap();
    let rows: Vec<_> = (0..205)
        .map(|_| add(&store, "head", None, "info", 10))
        .collect();
    let first = store.list_user_notices(None, 0, 10).unwrap();
    assert_eq!(
        first
            .notices
            .iter()
            .map(|row| row.notice.id)
            .collect::<Vec<_>>(),
        vec![rows[204].id]
    );
    assert_eq!(first.mutes, vec![mute.clone()]);
    let second = store.list_user_notices(first.next, 500, 10).unwrap();
    assert_eq!(second.notices.len(), 200);
    assert_eq!(second.notices.first().unwrap().notice.id, rows[203].id);
    assert_eq!(second.mutes, vec![mute.clone()]);
    let last = store.list_user_notices(second.next, 50, 10).unwrap();
    assert_eq!(last.notices.len(), 4);
    assert_eq!(last.mutes, vec![mute]);
    assert_eq!(last.next, None);
}

#[test]
fn app_transitions_are_idempotent_and_preserve_send_clock() {
    let (_scratch, store) = store();
    let mut row = add(&store, "head", None, "info", 10);
    assert_eq!(
        store.transition_user_notice(row.id, false, 20).unwrap(),
        Some((row.id, "read".into()))
    );
    store.transition_user_notice(row.id, false, 30).unwrap();
    assert_eq!(
        store.get_user_notice(row.id).unwrap().unwrap().read_at,
        Some(20)
    );
    row = store.get_user_notice(row.id).unwrap().unwrap();
    row.state = "resolved".into();
    row.resolved_at = Some(40);
    store.save_user_notice(&row).unwrap();
    assert_eq!(
        store.transition_user_notice(row.id, false, 50).unwrap(),
        Some((row.id, "resolved".into()))
    );
    assert_eq!(
        store.transition_user_notice(row.id, true, 60).unwrap(),
        Some((row.id, "dismissed".into()))
    );
    store.transition_user_notice(row.id, true, 70).unwrap();
    let row = store.get_user_notice(row.id).unwrap().unwrap();
    assert_eq!(
        (
            row.updated_at,
            row.read_at,
            row.dismissed_at,
            row.resolved_at
        ),
        (10, Some(20), Some(60), Some(40))
    );
    assert_eq!(
        store.list_user_notices(None, 50, 70).unwrap().notices.len(),
        0
    );
    assert_eq!(store.transition_user_notice(999, false, 70).unwrap(), None);
}

#[test]
fn app_mute_prefix_identity_stacking_later_end_and_lapse() {
    let (_scratch, store) = store();
    let row = add(&store, "head", Some(":x"), "urgent", 0);
    let prefix = store.mute_user_notice(row.id, "prefix", "1d", 0).unwrap();
    assert_eq!(
        prefix,
        store.mute_user_notice(row.id, "prefix", "1d", 0).unwrap()
    );
    assert_eq!(prefix.prefix.as_deref(), Some(""));
    assert_eq!(
        store
            .mute_user_notice(row.id, "prefix", "1d", 3_600_000)
            .unwrap()
            .until,
        Some(DAY + 3_600_000)
    );
    let sender = store
        .mute_user_notice(row.id, "sender", "forever", 0)
        .unwrap();
    assert_ne!(sender.id, prefix.id);
    assert_eq!(
        sender,
        store.mute_user_notice(row.id, "sender", "1d", DAY).unwrap()
    );
    let other = add(&store, "head", Some("a:x"), "urgent", 0);
    assert!(!prefix.matches(&other));
    store.unmute_user_notice(sender.id).unwrap();
    let another_sender = add(&store, "other", None, "info", 1);
    let replacement = store
        .mute_user_notice(another_sender.id, "sender", "1d", 1)
        .unwrap();
    assert!(replacement.id > sender.id);
    store.unmute_user_notice(sender.id).unwrap();
    assert!(store
        .with_read(|c| send::muted_conn(c, &another_sender, 2))
        .unwrap());
    assert!(!store.with_read(|c| send::muted_conn(c, &other, 1)).unwrap());
    assert!(store
        .with_read(|c| send::muted_conn(c, &row, 23 * 3_600_000))
        .unwrap());
    assert!(!store
        .with_read(|c| send::muted_conn(c, &row, 26 * 3_600_000))
        .unwrap());
    store.delete_expired_user_notices(26 * 3_600_000).unwrap();
    assert!(store
        .list_user_notices(None, 50, 0)
        .unwrap()
        .mutes
        .is_empty());
    let host = add(&store, "system", Some("host:x"), "urgent", 0);
    let hostname = add(&store, "system", Some("hostname:x"), "urgent", 0);
    let mute = store.mute_user_notice(host.id, "prefix", "7d", 0).unwrap();
    assert!(mute.id > replacement.id);
    assert!(mute.matches(&host));
    assert!(!mute.matches(&hostname));
    let keyless = add(&store, "head", None, "info", 0);
    for (id, scope, duration) in [
        (host.id, "sender", "1d"),
        (keyless.id, "prefix", "1d"),
        (row.id, "bogus", "1d"),
        (row.id, "sender", "bad"),
    ] {
        assert!(matches!(
            store.mute_user_notice(id, scope, duration, 0),
            Err(UserNoticeAppError::MuteInvalid)
        ));
    }
}

#[test]
fn a_deleted_notice_id_cannot_dismiss_a_new_notice() {
    let (_scratch, store) = store();
    let before = add(&store, "head", None, "info", 0);
    store.expire_user_notices(7 * DAY).unwrap();
    store.delete_expired_user_notices(37 * DAY).unwrap();
    let after = add(&store, "head", None, "info", 37 * DAY);
    assert!(after.id > before.id);
    assert_eq!(
        store
            .transition_user_notice(before.id, true, 37 * DAY)
            .unwrap(),
        None
    );
    assert_eq!(
        store.get_user_notice(after.id).unwrap().unwrap().state,
        "unread"
    );
}

#[test]
fn retention_clocks_and_unresolved_system_hold() {
    let (_scratch, store) = store();
    let info = add(&store, "head", None, "info", 0);
    store.transition_user_notice(info.id, true, DAY).unwrap();
    let attention = add(&store, "head", None, "attention", 0);
    let mut updated = add(&store, "head", None, "urgent", 0);
    updated.updated_at = 29 * DAY;
    store.save_user_notice(&updated).unwrap();
    let mut resolved = add(&store, "head", None, "attention", 0);
    resolved.resolved_at = Some(25 * DAY);
    resolved.state = "resolved".into();
    store.save_user_notice(&resolved).unwrap();
    let mut system = add(&store, "system", Some("host:x"), "urgent", 0);
    store.expire_user_notices(7 * DAY - 1).unwrap();
    assert_eq!(
        store.get_user_notice(info.id).unwrap().unwrap().expired_at,
        None
    );
    store.expire_user_notices(7 * DAY).unwrap();
    assert_eq!(
        store.get_user_notice(info.id).unwrap().unwrap().expired_at,
        Some(7 * DAY)
    );
    store.expire_user_notices(30 * DAY).unwrap();
    assert_eq!(
        store
            .get_user_notice(attention.id)
            .unwrap()
            .unwrap()
            .expired_at,
        Some(30 * DAY)
    );
    assert_eq!(
        store
            .get_user_notice(system.id)
            .unwrap()
            .unwrap()
            .expired_at,
        Some(30 * DAY)
    );
    assert_eq!(
        store
            .list_user_notices(None, 50, 31 * DAY)
            .unwrap()
            .notices
            .len(),
        2
    );
    store.expire_user_notices(32 * DAY).unwrap();
    assert_eq!(
        store
            .get_user_notice(resolved.id)
            .unwrap()
            .unwrap()
            .expired_at,
        Some(32 * DAY)
    );
    store.delete_expired_user_notices(37 * DAY - 1).unwrap();
    assert!(store.get_user_notice(info.id).unwrap().is_some());
    store.delete_expired_user_notices(37 * DAY).unwrap();
    assert!(store.get_user_notice(info.id).unwrap().is_none());
    store.delete_expired_user_notices(75 * DAY).unwrap();
    assert!(store.get_user_notice(attention.id).unwrap().is_none());
    system = store.get_user_notice(system.id).unwrap().unwrap();
    system.resolved_at = Some(75 * DAY);
    store.save_user_notice(&system).unwrap();
    store.delete_expired_user_notices(105 * DAY - 1).unwrap();
    assert!(store.get_user_notice(system.id).unwrap().is_some());
    store.delete_expired_user_notices(105 * DAY).unwrap();
    assert!(store.get_user_notice(system.id).unwrap().is_none());
}
