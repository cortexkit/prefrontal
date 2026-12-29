use super::*;
use crate::local_time::dated_time;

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
fn paid_choice_notice_query_reads_only_pending_launch_candidates() {
    let (_dir, store) = super::super::tests::store("paid-choice-query");
    let plan: Vec<String> = store
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {PAID_LAUNCH_WAIT_SQL}"))?
                .query_map([], |row| row.get(3))?
                .collect()
        })
        .unwrap();
    let details = plan.join("\n");
    println!(
        "SQLite {} paid launch waits:\n{details}",
        rusqlite::version()
    );
    assert!(
        details.contains("manager_task_queued_launch_idx"),
        "{details}"
    );
    assert!(plan.iter().any(|line| line.starts_with("SEARCH t USING") && line.contains("background_task_id=?")), "{details}");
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
    store.reconcile_quota_wait_notices(&waits, 900_099).unwrap();
    assert!(read().is_none());
    store.reconcile_quota_wait_notices(&waits, 900_100).unwrap();
    let first = read().unwrap();
    assert_eq!(first.delivered_severity, "attention");
    assert_eq!(
        first.body.as_deref(),
        Some(
            format!(
                "One task has waited since {}. The next try is at {}, and the work goes on by itself.",
                dated_time(100, 900_100),
                dated_time(2_000_000, 900_100)
            )
            .as_str()
        )
    );
    waits.push(wait("provider/other", "spec", "b", 100, 1_800_000));
    waits.push(wait("provider/model", "verdict", "c", 500, 1_000_000));
    waits.push(wait("provider/model", "mason", "a", 100, 1_500_000));
    store.reconcile_quota_wait_notices(&waits, 900_101).unwrap();
    let updated = read().unwrap();
    assert_eq!(updated.id, first.id);
    assert_eq!(updated.key, first.key);
    assert_eq!(updated.update_count, 2);
    assert_eq!(
        updated.body.as_deref(),
        Some(
            format!(
                "2 tasks have waited since {}. The next try is at {}, and the work goes on by itself.",
                dated_time(100, 900_101),
                dated_time(1_000_000, 900_101)
            )
            .as_str()
        )
    );
    let other = store
        .get_user_notice_by_key("system", "system", &key("provider/other"))
        .unwrap()
        .unwrap();
    assert_ne!(other.id, first.id);
    store.reconcile_quota_wait_notices(&waits, 950_000).unwrap();
    assert_eq!(
        read().unwrap(),
        updated,
        "unchanged facts must not churn the notice"
    );
    store.reconcile_quota_wait_notices(&[], 1_000_000).unwrap();
    assert_eq!(read().unwrap().resolved_at, Some(1_000_000));
    waits = vec![wait("provider/model", "mason", "new", 1_100_000, 3_000_000)];
    store
        .reconcile_quota_wait_notices(&waits, 1_999_999)
        .unwrap();
    assert_eq!(read().unwrap().state, "resolved");
    store
        .reconcile_quota_wait_notices(&waits, 2_000_000)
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
    store.reconcile_quota_wait_notices(&waits, 900_000).unwrap();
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
    store.reconcile_quota_wait_notices(&waits, 960_000).unwrap();
    let refreshed = store.get_user_notice(row.id).unwrap().unwrap();
    assert_eq!(refreshed.state, "dismissed");
    assert_eq!(refreshed.dismissed_at, row.dismissed_at);
    assert_eq!(refreshed.pushed_at, row.pushed_at);
    assert_eq!(refreshed.pushed_update_count, Some(1));
    assert_eq!(refreshed.update_count, 2);
}
