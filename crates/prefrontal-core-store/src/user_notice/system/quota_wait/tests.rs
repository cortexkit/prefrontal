use super::*;

fn content() -> UserNoticeContent {
    UserNoticeContent {
        title: "{model}".into(),
        body: Some("{count}|{counts}|{oldest_wait_start}|{next_check_time}".into()),
        severity: "attention".into(),
        key: None,
        attachments: None,
    }
}

fn wait(model: &str, kind: &str, id: &str, since: i64, next: i64) -> QuotaWait {
    QuotaWait {
        scope: model.into(),
        model: model.into(),
        kind: kind.into(),
        workload: id.into(),
        since,
        next_check: next,
    }
}

#[test]
fn quota_wait_threshold_group_updates_resolution_and_new_episode() {
    let (_dir, store) = super::super::tests::store("quota-wait-episodes");
    let mut waits = vec![wait("provider/model", "mason", "a", 100, 2_000_000)];
    let read = || {
        store
            .get_user_notice_by_key("system", "system", &key("provider/model"))
            .unwrap()
    };
    store
        .reconcile_quota_wait_notices(&waits, 900_099, &content())
        .unwrap();
    assert!(read().is_none());
    store
        .reconcile_quota_wait_notices(&waits, 900_100, &content())
        .unwrap();
    let first = read().unwrap();
    assert_eq!(first.delivered_severity, "attention");
    assert_eq!(
        first.body.as_deref(),
        Some(
            format!(
                "1|1 worker|{}|{}",
                local_time(100, 900_100),
                local_time(2_000_000, 900_100)
            )
            .as_str()
        )
    );
    waits.push(wait("provider/other", "spec", "b", 100, 1_800_000));
    waits.push(wait("provider/model", "verdict", "c", 500, 1_000_000));
    waits.push(wait("provider/model", "mason", "a", 100, 1_500_000));
    store
        .reconcile_quota_wait_notices(&waits, 900_101, &content())
        .unwrap();
    let updated = read().unwrap();
    assert_eq!(updated.id, first.id);
    assert_eq!(updated.key, first.key);
    assert_eq!(updated.update_count, 2);
    assert_eq!(
        updated.body.as_deref(),
        Some(
            format!(
                "2|1 worker, 1 Athena consult|{}|{}",
                local_time(100, 900_101),
                local_time(1_000_000, 900_101)
            )
            .as_str()
        )
    );
    let other = store
        .get_user_notice_by_key("system", "system", &key("provider/other"))
        .unwrap()
        .unwrap();
    assert_ne!(other.id, first.id);
    store
        .reconcile_quota_wait_notices(&waits, 950_000, &content())
        .unwrap();
    assert_eq!(
        read().unwrap(),
        updated,
        "unchanged facts must not churn the notice"
    );
    store
        .reconcile_quota_wait_notices(&[], 1_000_000, &content())
        .unwrap();
    assert_eq!(read().unwrap().resolved_at, Some(1_000_000));
    waits = vec![wait("provider/model", "mason", "new", 1_100_000, 3_000_000)];
    store
        .reconcile_quota_wait_notices(&waits, 1_999_999, &content())
        .unwrap();
    assert_eq!(read().unwrap().state, "resolved");
    store
        .reconcile_quota_wait_notices(&waits, 2_000_000, &content())
        .unwrap();
    let reopened = read().unwrap();
    assert_eq!(reopened.id, first.id);
    assert_eq!(reopened.state, "unread");
    assert_eq!(reopened.resolved_at, None);
    assert_eq!(reopened.update_count, 3);
}

#[test]
fn quota_wait_refresh_preserves_dismissal_and_push_reservation() {
    let (_dir, store) = super::super::tests::store("quota-wait-dismissal");
    let waits = vec![wait("p/m", "mason", "a", 0, 2_000_000)];
    store
        .reconcile_quota_wait_notices(&waits, 900_000, &content())
        .unwrap();
    let mut row = store
        .get_user_notice_by_key("system", "system", &key("p/m"))
        .unwrap()
        .unwrap();
    row.state = "dismissed".into();
    row.dismissed_at = Some(900_001);
    row.pushed_at = Some(900_000);
    row.pushed_update_count = Some(1);
    store.save_user_notice(&row).unwrap();
    let waits = vec![wait("p/m", "mason", "a", 0, 3_000_000)];
    store
        .reconcile_quota_wait_notices(&waits, 960_000, &content())
        .unwrap();
    let refreshed = store.get_user_notice(row.id).unwrap().unwrap();
    assert_eq!(refreshed.state, "dismissed");
    assert_eq!(refreshed.dismissed_at, row.dismissed_at);
    assert_eq!(refreshed.pushed_at, row.pushed_at);
    assert_eq!(refreshed.pushed_update_count, Some(1));
    assert_eq!(refreshed.update_count, 2);
}
