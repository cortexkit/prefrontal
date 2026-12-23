use super::*;
use crate::user_notice::system::tests::{content, store};

fn stall(store: &AlfonsoCoreStore, kind: &str, id: &str, count: i64) {
    store.with_conn(|c| c.execute(
        "INSERT INTO owned_execution_stall(kind,execution_id,owner,stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason)
         VALUES(?1,?2,'head-a',0,0,3600000,?3,'no_movement')
         ON CONFLICT(kind,execution_id) DO UPDATE SET notice_count=excluded.notice_count",
        params![kind,id,count],
    )).unwrap();
}

#[test]
fn stall_text_names_the_work_and_how_long_it_has_been_stuck() {
    let labels: Vec<_> = ["task", "sidekick", "consult", "other"]
        .into_iter()
        .map(work_label)
        .collect();
    assert_eq!(
        labels,
        ["worker", "reader", "Athena consult", "delegated work"]
    );
    let minute = 60_000;
    for (stuck, text) in [
        (0, "a minute"),
        (45 * minute, "45 minutes"),
        (119 * minute, "119 minutes"),
        (150 * minute, "2 hours"),
    ] {
        assert_eq!(stuck_for(0, stuck), text);
    }
}

fn clear(store: &AlfonsoCoreStore) {
    store
        .with_conn(|c| c.execute("DELETE FROM owned_execution_stall", []))
        .unwrap();
}

#[test]
fn second_owner_alert_raises_attention_once_for_each_execution_kind() {
    let (_dir, store) = store("notice-stall-threshold");
    let identities = [
        ("task", "bg_dispatch_0000006789abcdef01234567"),
        ("sidekick", "sk_worker_00000000-0000-4000-8000-000000000118"),
        ("consult", "ct_fa4e0000-0000-4000-8000-000000000023"),
    ];
    for (kind, id) in identities {
        stall(&store, kind, id, 1);
    }
    WRITES.with(|writes| writes.set(0));
    assert!(store
        .scan_user_notice_stalls(0, &content("attention"))
        .unwrap()
        .is_empty());
    assert_eq!(WRITES.with(|writes| writes.get()), 0);
    for (kind, id) in identities {
        stall(&store, kind, id, 2);
    }
    let mut text = content("attention");
    text.body = Some("{agent} {work} {execution_id} {stuck_for}".into());
    let ids = store.scan_user_notice_stalls(1, &text).unwrap();
    assert_eq!(ids.len(), 3);
    assert_eq!(WRITES.with(|writes| writes.get()), 3);
    for (kind, execution_id) in identities {
        let key = format!("exec:{kind}:{execution_id}");
        assert!(valid_system_notice_key(&key));
        let row = store
            .get_user_notice_by_key("system", "system", &key)
            .unwrap()
            .unwrap();
        assert_eq!(row.delivered_severity, "attention");
        assert_eq!(row.subject_agent_id, None);
        assert_eq!(row.update_count, 1);
        assert_eq!(row.last_pushed_severity, None);
        assert_eq!(
            row.body,
            Some(format!(
                "head-a {} {execution_id} a minute",
                work_label(kind)
            ))
        );
    }
    assert_eq!(
        store
            .with_read(|c| c
                .query_row("SELECT count(*) FROM user_notice_send_charge", [], |r| r
                    .get::<_, i64>(0)))
            .unwrap(),
        0
    );
    WRITES.with(|writes| writes.set(0));
    for (kind, id) in identities {
        stall(&store, kind, id, 3);
    }
    assert!(store.scan_user_notice_stalls(2, &text).unwrap().is_empty());
    assert_eq!(WRITES.with(|writes| writes.get()), 0);
    clear(&store);
    assert!(store.scan_user_notice_stalls(3, &text).unwrap().is_empty());
    assert_eq!(WRITES.with(|writes| writes.get()), 3);
    for id in ids {
        assert_eq!(
            store.get_user_notice(id).unwrap().unwrap().resolved_at,
            Some(3)
        );
    }
}

#[test]
fn held_stall_preserves_read_dismissed_and_expired_rows_until_clear_and_recurrence() {
    const DAY: i64 = 86_400_000;
    for state in ["read", "dismissed"] {
        let (dir, store) = store("notice-stall-lifecycle");
        stall(&store, "task", "bg_dispatch_stalled", 2);
        let id = store
            .scan_user_notice_stalls(0, &content("attention"))
            .unwrap()[0];
        let pushed = store
            .schedule_user_notice_attention(&|| 0)
            .unwrap()
            .unwrap();
        assert_eq!(
            pushed.notices.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![id]
        );
        store.with_conn(|c| c.execute("UPDATE user_notice SET state=?1,read_at=1,dismissed_at=CASE WHEN ?1='dismissed' THEN 1 END WHERE id=?2", params![state,id])).unwrap();
        for now in [60_000, 120_000, 180_000] {
            assert!(store
                .scan_user_notice_stalls(now, &content("attention"))
                .unwrap()
                .is_empty());
            let row = store.get_user_notice(id).unwrap().unwrap();
            assert_eq!(row.state, state);
            assert_eq!(row.updated_at, 0);
        }
        store.expire_user_notices(31 * DAY).unwrap();
        store.delete_expired_user_notices(75 * DAY).unwrap();
        drop(store);
        let descriptor = crate::dev_descriptor(
            "notice-stall-lifecycle",
            dir.join("store.db").to_string_lossy(),
        );
        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        WRITES.with(|writes| writes.set(0));
        assert!(store
            .scan_user_notice_stalls(75 * DAY, &content("attention"))
            .unwrap()
            .is_empty());
        assert_eq!(WRITES.with(|writes| writes.get()), 0);
        let row = store.get_user_notice(id).unwrap().unwrap();
        assert!(row.expired_at.is_some());
        assert_eq!(row.update_count, 1);
        assert_eq!(row.updated_at, 0);
        clear(&store);
        store
            .scan_user_notice_stalls(75 * DAY + 1, &content("attention"))
            .unwrap();
        let row = store.get_user_notice(id).unwrap().unwrap();
        assert_eq!(row.resolved_at, Some(75 * DAY + 1));
        assert_eq!(
            row.state,
            if state == "dismissed" {
                "dismissed"
            } else {
                "resolved"
            }
        );
        store.delete_expired_user_notices(90 * DAY).unwrap();
        assert!(store.get_user_notice(id).unwrap().is_some());
        stall(&store, "task", "bg_dispatch_stalled", 2);
        assert_eq!(
            store
                .scan_user_notice_stalls(90 * DAY, &content("attention"))
                .unwrap(),
            vec![id]
        );
        let row = store.get_user_notice(id).unwrap().unwrap();
        assert_eq!(row.update_count, 2);
        assert_eq!(row.state, "unread");
        assert_eq!(row.resolved_at, None);
        assert_eq!(row.expired_at, None);
        assert_eq!(row.last_pushed_severity, None);
        assert!(store
            .schedule_user_notice_attention(&|| 90 * DAY)
            .unwrap()
            .is_some());
        clear(&store);
        store
            .scan_user_notice_stalls(90 * DAY + 1, &content("attention"))
            .unwrap();
        store.expire_user_notices(98 * DAY).unwrap();
        store.delete_expired_user_notices(129 * DAY).unwrap();
        assert!(store.get_user_notice(id).unwrap().is_none());
    }
}

#[test]
fn stall_changes_recheck_both_edges_under_the_writer_and_reject_unusable_ids() {
    let (_dir, store) = store("notice-stall-recheck");
    stall(&store, "task", "bg_dispatch_race", 2);
    let keys = store.with_read(changes).unwrap();
    assert_eq!(keys, ["exec:task:bg_dispatch_race"]);
    clear(&store);
    let apply = |key: &str| {
        store
            .with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let raised = reconcile_stall(&tx, key, &content("attention"), 1)?;
                tx.commit()?;
                Ok(raised)
            })
            .unwrap()
    };
    assert_eq!(apply(&keys[0]), None);
    assert!(store
        .get_user_notice_by_key("system", "system", &keys[0])
        .unwrap()
        .is_none());
    stall(&store, "task", "bg_dispatch_race", 2);
    let id = store
        .scan_user_notice_stalls(2, &content("attention"))
        .unwrap()[0];
    clear(&store);
    let keys = store.with_read(changes).unwrap();
    stall(&store, "task", "bg_dispatch_race", 2);
    assert_eq!(apply(&keys[0]), None);
    assert_eq!(
        store.get_user_notice(id).unwrap().unwrap().resolved_at,
        None
    );
    for invalid in ["bad/id".to_owned(), "x".repeat(129)] {
        stall(&store, "task", &invalid, 2);
        WRITES.with(|writes| writes.set(0));
        assert!(store
            .scan_user_notice_stalls(3, &content("attention"))
            .is_err());
        assert_eq!(WRITES.with(|writes| writes.get()), 0);
        store
            .with_conn(|c| {
                c.execute(
                    "DELETE FROM owned_execution_stall WHERE execution_id=?1",
                    [&invalid],
                )
            })
            .unwrap();
    }
}

/// The operator's snapshot stays local; APFS clones isolate every rehearsal.
#[cfg(target_os = "macos")]
#[test]
#[ignore = "requires the operator's local live-store snapshot and APFS cloning"]
fn local_live_copy_stall_scan_writer_measurement() {
    let root = std::env::current_dir().unwrap();
    let source = root.join("target/scratch/store-core.db");
    assert!(source.exists());
    let scratch = crate::ScratchDir::new("notice-stall-live-rehearsal");
    let clone = |from: &std::path::Path, to: &std::path::Path| {
        assert!(std::process::Command::new("cp")
            .arg("-c")
            .arg(from)
            .arg(to)
            .status()
            .unwrap()
            .success());
    };
    let seeded = scratch.join("seeded.db");
    clone(&source, &seeded);
    let start = std::time::Instant::now();
    let seed = match crate::open_production_copy(seeded.to_string_lossy(), AlfonsoCoreStore::open) {
        Ok(store) => store,
        Err(error) if error.to_string().contains("store_ahead: namespace consult") => {
            eprintln!("LOCAL LIVE COPY normal open refused: {error}");
            crate::open_production_copy(
                seeded.to_string_lossy(),
                AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
            )
            .unwrap()
        }
        Err(error) => panic!("live-copy open failed: {error}"),
    };
    let open_time = start.elapsed();
    let now = crate::now_ms();
    seed.with_conn(|c| c.execute("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<719)
        INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,delivered_severity,title,created_at,updated_at,resolved_at,expired_at)
        SELECT 'agent',a.agent_id,a.agent_id,'attention','attention','stall-rehearsal-fixture',?1-30*86400000,
            ?1-(29-(n.x%600)/20)*86400000,CASE WHEN n.x>=600 THEN ?1-86400000 END,CASE WHEN n.x>=660 THEN ?1-86400000 END
        FROM n CROSS JOIN agent a WHERE a.role IN ('assistant','workspace_head','head') AND a.terminal_reason IS NULL AND a.residence_state='live'", [now])).unwrap();
    seed.with_conn(|c| c.execute("INSERT INTO user_notice_send_charge SELECT sender_kind,sender_id,NULL,id,'daily',0,updated_at FROM user_notice WHERE title='stall-rehearsal-fixture'", [])).unwrap();
    for (kind, id) in [
        ("task", "bg_dispatch_s6_rehearsal"),
        ("sidekick", "sk_worker_s6_rehearsal"),
        ("consult", "ct_s6_rehearsal"),
    ] {
        stall(&seed, kind, id, 2);
    }
    let counts: (i64, i64, i64, i64) = seed.with_read(|c| c.query_row(
        "SELECT (SELECT count(*) FROM agent WHERE role IN ('assistant','workspace_head','head') AND terminal_reason IS NULL AND residence_state='live'),
        (SELECT count(*) FROM user_notice),(SELECT count(*) FROM user_notice_send_charge),(SELECT count(*) FROM owned_execution_stall WHERE notice_count>=2)",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    )).unwrap();
    seed.with_conn(|c| c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)"))
        .unwrap();
    drop(seed);
    let mut raise_max = std::time::Duration::ZERO;
    let mut clear_max = std::time::Duration::ZERO;
    let mut raised_count = 0;
    for run in 0..5 {
        let path = scratch.join(format!("run-{run}.db"));
        clone(&seeded, &path);
        let store = crate::open_production_copy(
            path.to_string_lossy(),
            AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
        )
        .unwrap();
        MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        WRITES.with(|writes| writes.set(0));
        let raised = store
            .scan_user_notice_stalls(now, &content("attention"))
            .unwrap();
        raised_count = raised.len();
        assert!(raised_count >= 4);
        assert_eq!(WRITES.with(|writes| writes.get()), raised_count);
        let raise_hold = MAX_HOLD.with(|max| max.get());
        raise_max = raise_max.max(raise_hold);
        WRITES.with(|writes| writes.set(0));
        assert!(store
            .scan_user_notice_stalls(now + 1, &content("attention"))
            .unwrap()
            .is_empty());
        assert_eq!(WRITES.with(|writes| writes.get()), 0);
        clear(&store);
        MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        WRITES.with(|writes| writes.set(0));
        store
            .scan_user_notice_stalls(now + 2, &content("attention"))
            .unwrap();
        assert_eq!(WRITES.with(|writes| writes.get()), raised_count);
        let clear_hold = MAX_HOLD.with(|max| max.get());
        clear_max = clear_max.max(clear_hold);
        eprintln!("LOCAL LIVE COPY stall run={run} raised={raised_count}, writer raise={raise_hold:?}, clear={clear_hold:?}");
    }
    eprintln!("LOCAL LIVE COPY stall: open attempt plus timing seam={open_time:?}; S6 migrations=0; live_heads={}, notice_rows={}, charge_rows={}, escalated_stall_rows={}, raised={raised_count}; five-run writer max raise={raise_max:?}, clear={clear_max:?}", counts.0,counts.1,counts.2,counts.3);
}
