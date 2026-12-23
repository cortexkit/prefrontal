use super::super::tests::{content, store};
use super::*;
use crate::inbox::{ActivityObservation, ClaimTrigger, InboxContext};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

const DAY: i64 = 86_400_000;

#[test]
fn outage_last_landing_seeks_one_index_entry_per_head() {
    let (_scratch, store) = store("outage-landing-plan");
    store.with_conn(|c| c.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048),
         targets(kind,id,state) AS (VALUES('head','head','landed'),('worker','head','landed'),
             ('head','other','landed'),('head','head','retired'))
         INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
             idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state,terminal_at_ms)
         SELECT kind||'-'||id||'-'||state||'-'||i,'core','fixture',kind,id,'fixture',
             kind||'-'||id||'-'||state||'-'||i,'{}','wake',0,0,state,
             CASE WHEN kind='head' AND id='head' AND state='landed' THEN i ELSE i+10000 END
         FROM n CROSS JOIN targets;
         INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
             idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state)
         VALUES('null-landing','core','fixture','head','null','fixture','null','{}','wake',0,0,'landed');"
    )).unwrap();
    store
        .with_read(|c| {
            let details = c
                .prepare(&format!("EXPLAIN QUERY PLAN {LAST_HEAD_LANDING_SQL}"))?
                .query_map(["head"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                details
                    .iter()
                    .any(|detail| detail.contains("SEARCH inbox_item")
                        && detail.contains("inbox_head_landed_at_idx")),
                "{details:?}"
            );
            assert!(details
                .iter()
                .all(|detail| !detail.contains("USE TEMP B-TREE")));
            for (head, expected) in [("head", Some(2048)), ("null", None), ("absent", None)] {
                let mut statement = c.prepare(LAST_HEAD_LANDING_SQL)?;
                let last: Option<i64> = statement.query_row([head], |r| r.get(0))?;
                assert_eq!(last, expected);
                let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                // Naming an index alone does not prove MAX skips the older landings.
                assert!(steps < 50, "{head}: {steps} VM steps, {details:?}");
            }
            Ok(())
        })
        .unwrap();
}

fn post(store: &AlfonsoCoreStore, head: &str, key: &str, at: i64) -> String {
    store
        .inbox_insert(
            &InboxContext::core("fixture", Attention::Wake),
            &InboxTarget::Head(head.into()),
            &Notice::new(key, Content::text("fixture"), Attention::Wake),
            &[],
            at,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn plan(store: &AlfonsoCoreStore, head: &str, now: i64) -> InboxClaim {
    let target = InboxTarget::Head(head.into());
    InboxClaim {
        expected_residence_epoch: store
            .inbox_target_residence(&target)
            .unwrap()
            .unwrap()
            .epoch,
        candidate_ids: store
            .inbox_pending_items(&target)
            .unwrap()
            .into_iter()
            .map(|item| item.item_id)
            .collect(),
        target,
        trigger: ClaimTrigger::Wake,
        ride_only_ids: Vec::new(),
        now_ms: now,
        observation: ActivityObservation {
            boot_id: "fixture".into(),
            sequence: 1,
            idle: true,
            capabilities: serde_json::json!({}),
        },
    }
}

fn deliver_after(store: &AlfonsoCoreStore, item: &str, at: u64) {
    let mut notice = store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .into_iter()
        .find(|row| row.item_id == item)
        .unwrap()
        .notice;
    notice.deliver_after_ms = Some(at);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET deliver_after_ms=?2,notice_json=?3 WHERE item_id=?1",
                params![
                    item,
                    crate::sql_int::bind(at)?,
                    serde_json::to_string(&notice).unwrap()
                ],
            )
        })
        .unwrap();
}

fn runner(store: &AlfonsoCoreStore, head: &str, session: &str) {
    store
        .register_inbox_test_head(head, "broca", session)
        .unwrap();
    store.with_conn(|c| c.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
        VALUES(?1,'thalamus','broca',?2,'/fixture','{}','{}','fixture',0,0,0)", params![head, session])).unwrap();
}

#[test]
fn outage_raises_once_resolves_on_any_head_landing_and_reopens_same_row() {
    let (_scratch, store) = store("outage-runner");
    runner(&store, "head-a", "session-a");
    runner(&store, "head-b", "session-b");
    post(&store, "head-a", "old", 0);
    let other = post(&store, "head-b", "other", 0);
    let content = content("urgent");
    let scan = |now| {
        store
            .scan_user_notice_outages(&[plan(&store, "head-a", now)], now, &content)
            .unwrap()
    };
    assert!(scan(OUTAGE_MS).is_empty());
    let ids = scan(OUTAGE_MS + 1);
    assert_eq!(ids.len(), 1);
    let original = store.get_user_notice(ids[0]).unwrap().unwrap();
    assert_eq!(original.key.as_deref(), Some("runner:thalamus"));
    assert_eq!(original.pushed_update_count, Some(1));
    assert_eq!(original.subject_agent_id, None);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE user_notice SET state='read',read_at=1 WHERE id=?1",
                [original.id],
            )
        })
        .unwrap();
    for now in [OUTAGE_MS + 60_000, OUTAGE_MS + 120_000, OUTAGE_MS + 180_000] {
        let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
        assert!(scan(now).is_empty());
        assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), changes);
        let row = store.get_user_notice(original.id).unwrap().unwrap();
        assert_eq!(row.state, "read");
        assert_eq!(row.updated_at, original.updated_at);
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE user_notice SET state='dismissed',dismissed_at=1 WHERE id=?1",
                [original.id],
            )
        })
        .unwrap();
    for day in [31, 61, 75] {
        store.expire_user_notices(day * DAY).unwrap();
        store.delete_expired_user_notices(day * DAY).unwrap();
        let changes = store.with_conn(|c| Ok(c.total_changes())).unwrap();
        assert!(scan(day * DAY).is_empty());
        assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), changes);
        let row = store.get_user_notice(original.id).unwrap().unwrap();
        assert_eq!(row.state, "dismissed");
        assert_eq!(row.update_count, 1);
        assert_eq!(row.updated_at, original.updated_at);
        assert!(row.expired_at.is_some());
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
                params![other, 75 * DAY],
            )
        })
        .unwrap();
    assert!(scan(75 * DAY).is_empty());
    assert_eq!(
        store
            .get_user_notice(original.id)
            .unwrap()
            .unwrap()
            .resolved_at,
        Some(75 * DAY)
    );
    assert_eq!(scan(75 * DAY + OUTAGE_MS + 1), vec![original.id]);
    let row = store.get_user_notice(original.id).unwrap().unwrap();
    assert_eq!(row.state, "unread");
    assert_eq!(row.update_count, 2);
    assert_eq!(row.expired_at, None);
    assert_eq!(row.pushed_update_count, Some(2));
}

#[test]
fn runner_outage_claim_guards_exclude_ride_future_unconfirmed_and_dnd() {
    let (_scratch, store) = store("outage-guards");
    runner(&store, "head", "session");
    let item = post(&store, "head", "old", 0);
    let now = 15 * 60_000;
    let content = content("urgent");
    let mut request = plan(&store, "head", now);
    request.ride_only_ids = vec![item.clone()];
    assert!(store
        .scan_user_notice_outages(&[request.clone()], now, &content)
        .unwrap()
        .is_empty());
    request.ride_only_ids.clear();
    deliver_after(&store, &item, (now + 1) as u64);
    assert!(store
        .scan_user_notice_outages(&[request.clone()], now, &content)
        .unwrap()
        .is_empty());
    deliver_after(&store, &item, 0);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='unconfirmed' WHERE item_id=?1",
                [&item],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_outages(&[request.clone()], now, &content)
        .unwrap()
        .is_empty());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='pending' WHERE item_id=?1",
                [&item],
            )
        })
        .unwrap();
    store.with_conn(|c| c.execute("INSERT INTO inbox_dnd_layer(agent_id,layer,until_ms,created_at_ms,updated_at_ms) VALUES('head','agent_self',99999999,0,0)", [])).unwrap();
    assert!(store
        .scan_user_notice_outages(&[request.clone()], now, &content)
        .unwrap()
        .is_empty());
    store
        .with_conn(|c| c.execute("DELETE FROM inbox_dnd_layer", []))
        .unwrap();
    let ids = store
        .scan_user_notice_outages(&[request], now, &content)
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        store
            .get_user_notice(ids[0])
            .unwrap()
            .unwrap()
            .key
            .as_deref(),
        Some("runner:thalamus")
    );
}

#[test]
fn outage_pi_uses_stable_delivery_owner_and_later_deliver_after_age() {
    let (_scratch, store) = store("outage-pi");
    store
        .register_inbox_test_head("head", "pi", "session-uuid")
        .unwrap();
    let item = post(&store, "head", "old", 0);
    deliver_after(&store, &item, 300000);
    let content = content("urgent");
    for now in [600001, 900000] {
        assert!(store
            .scan_user_notice_outages(&[plan(&store, "head", now)], now, &content)
            .unwrap()
            .is_empty());
    }
    let ids = store
        .scan_user_notice_outages(&[plan(&store, "head", 900001)], 900001, &content)
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        store
            .get_user_notice(ids[0])
            .unwrap()
            .unwrap()
            .key
            .as_deref(),
        Some("host:pi-plugin:session-uuid")
    );
}

#[test]
fn seeded_copy_system_scans_write_one_condition_per_transaction() {
    let owner = "system-scan-holds";
    let (_scratch, seed) = store(owner);
    for n in 0..20 {
        let head = format!("head-{n}");
        runner(&seed, &head, &format!("session-{n}"));
        post(&seed, &head, "old", 0);
        seed.with_conn(|c| c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id)
            VALUES(?1,'user','session','fixture',0,?2)",params![format!("ask_{n:016x}"),head])).unwrap();
    }
    seed.with_conn(|c| c.execute_batch("BEGIN;
        WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<23999)
        INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,delivered_severity,title,created_at,updated_at,resolved_at,expired_at)
        SELECT 'agent','head-'||(x%20),'head-'||(x%20),'attention','attention','fixture',0,
            (x%30)*86400000,CASE WHEN x>=12000 THEN 20*86400000 END,CASE WHEN x>=18000 THEN 10*86400000 END FROM n;
        INSERT INTO user_notice_send_charge SELECT sender_kind,sender_id,NULL,id,'daily',0,updated_at FROM user_notice;
        COMMIT;")).unwrap();
    let mut decision_max = std::time::Duration::ZERO;
    let mut outage_max = std::time::Duration::ZERO;
    for _ in 0..5 {
        let copy_dir = crate::ScratchDir::new("system-scan-copy");
        let copy = copy_dir.join("store.db");
        seed.with_conn(|c| c.execute("VACUUM INTO ?1", [copy.to_string_lossy().as_ref()]))
            .unwrap();
        let descriptor = crate::dev_descriptor(owner, copy.to_string_lossy());
        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        super::super::MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        assert!(store
            .scan_user_notice_decision_wait(0, 180 * 60_000, &content("attention"))
            .unwrap()
            .is_empty());
        super::super::WRITES.with(|writes| writes.set(0));
        assert_eq!(
            store
                .scan_user_notice_decision_wait(31 * DAY, 180 * 60_000, &content("attention"))
                .unwrap()
                .len(),
            20
        );
        // Twenty raised questions must take twenty separate short writes.
        assert!(super::super::WRITES.with(|writes| writes.get()) >= 20);
        decision_max = decision_max.max(super::super::MAX_HOLD.with(|max| max.get()));
        let requests: Vec<_> = (0..20)
            .map(|n| plan(&store, &format!("head-{n}"), 31 * DAY))
            .collect();
        super::super::MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        assert_eq!(
            store
                .scan_user_notice_outages(&requests, 31 * DAY, &content("urgent"))
                .unwrap()
                .len(),
            1
        );
        outage_max = outage_max.max(super::super::MAX_HOLD.with(|max| max.get()));
    }
    eprintln!("seeded VACUUM copies (20 heads, 30 days x 20/day plus 12000 tail rows and 24000 charges), 5 runs: decision-wait max={decision_max:?}; outage max={outage_max:?}");
}

/// This operator-supplied snapshot must stay on the local APFS volume. Build
/// the test binary elsewhere, then run only this ignored test on the local copy.
#[cfg(target_os = "macos")]
#[test]
#[ignore = "requires the operator's local live-store snapshot and APFS cloning"]
fn local_live_copy_system_scans_writer_holds_under_fifty_ms() {
    let root = std::env::current_dir().unwrap();
    let source = root.join("target/notices-live/store-core.db");
    assert!(root.join("target/notices-live/READY").exists());
    let scratch = root.join("target/scratch/user-notice-live-rehearsal");
    std::fs::create_dir_all(&scratch).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
    let _cleanup = Cleanup(scratch.clone());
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
    let migration = start.elapsed();
    seed.with_read(|c| {
        c.prepare("SELECT id,sender_kind,sender_id,subject_agent_id,key,requested_severity,delivered_severity,
            last_pushed_severity,pushed_update_count,rate_limit_mark,update_count,title,body,attachments,resolution,state,
            created_at,updated_at,read_at,dismissed_at,resolved_at,expired_at,pushed_at FROM user_notice")?;
        let tables:i64=c.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN
            ('user_notice','user_notice_attention','user_notice_client_reply','user_notice_mute','user_notice_send_charge','user_notice_summary_push')",[],|r|r.get(0))?;
        assert_eq!(tables,6);
        let unique:bool=c.query_row("SELECT \"unique\" FROM pragma_index_list('user_notice') WHERE name='user_notice_sender_key'",[],|r|r.get(0))?;
        assert!(unique);
        Ok(())
    }).unwrap();
    let now = crate::now_ms();
    let scan_now = now + 2 * 60_000;
    let live_heads:i64=seed.with_read(|c|c.query_row("SELECT count(*) FROM agent WHERE role IN ('assistant','workspace_head','head') AND terminal_reason IS NULL AND residence_state='live'",[],|r|r.get(0))).unwrap();
    seed.with_conn(|c| c.execute("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<719)
        INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,delivered_severity,title,created_at,updated_at,resolved_at,expired_at)
        SELECT 'agent',a.agent_id,a.agent_id,'attention','attention','fixture',?1-30*86400000,
            ?1-(29-(n.x%600)/20)*86400000,CASE WHEN n.x>=600 THEN ?1-86400000 END,CASE WHEN n.x>=660 THEN ?1-86400000 END
        FROM n CROSS JOIN agent a WHERE a.role IN ('assistant','workspace_head','head') AND a.terminal_reason IS NULL AND a.residence_state='live'",[now])).unwrap();
    seed.with_conn(|c| c.execute("INSERT INTO user_notice_send_charge SELECT sender_kind,sender_id,NULL,id,'daily',0,updated_at FROM user_notice WHERE title='fixture'",[])).unwrap();
    let (key, head) = seed
        .with_read(|c| {
            Ok(heads(c)?
                .into_iter()
                .find(|(key, _)| key.starts_with("runner:"))
                .map(|(key, heads)| (key, heads[0].clone()))
                .expect("a runner-hosted live head"))
        })
        .unwrap();
    post(&seed, &head, "system-rehearsal-witness", now - 15 * 60_000);
    seed.with_conn(|c| c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,head_agent_id)
        VALUES('ask_s5_rehearsal','user','rehearsal','fixture',?1,?2)",params![now-179*60_000,head])).unwrap();
    let rows: (i64, i64, i64, i64) = seed
        .with_read(|c| {
            c.query_row(
                "SELECT (SELECT count(*) FROM ask_requests),(SELECT count(*) FROM inbox_item),
        (SELECT count(*) FROM user_notice),(SELECT count(*) FROM user_notice_send_charge)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
        })
        .unwrap();
    let decisions: i64 = seed
        .with_read(|c| {
            c.query_row(
                &format!(
                    "SELECT count(*) FROM ask_requests a WHERE {} AND asked_at<?1 AND asked_at>?2",
                    super::super::head_pending()
                ),
                [scan_now - 180 * 60_000, now - 180 * 60_000],
                |r| r.get(0),
            )
        })
        .unwrap();
    seed.with_conn(|c| c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)"))
        .unwrap();
    drop(seed);
    let mut decision_max = std::time::Duration::ZERO;
    let mut outage_max = std::time::Duration::ZERO;
    let mut planned_heads = 0;
    let mut planned_items = 0;
    for run in 0..5 {
        let path = scratch.join(format!("run-{run}.db"));
        clone(&seeded, &path);
        let store = crate::open_production_copy(
            path.to_string_lossy(),
            AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
        )
        .unwrap();
        let requests: Vec<_> = store
            .user_notice_outage_heads()
            .unwrap()
            .into_iter()
            .map(|head| plan(&store, &head, scan_now))
            .collect();
        planned_heads = requests.len();
        planned_items = requests
            .iter()
            .map(|request| request.candidate_ids.len())
            .sum::<usize>();
        super::super::MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        assert!(store
            .scan_user_notice_decision_wait(now, 180 * 60_000, &content("attention"))
            .unwrap()
            .is_empty());
        assert!(!store
            .scan_user_notice_decision_wait(scan_now, 180 * 60_000, &content("attention"))
            .unwrap()
            .is_empty());
        decision_max = decision_max.max(super::super::MAX_HOLD.with(|max| max.get()));
        super::super::MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
        let raised = store
            .scan_user_notice_outages(&requests, scan_now, &content("urgent"))
            .unwrap();
        assert!(raised.iter().any(|id| store
            .get_user_notice(*id)
            .unwrap()
            .unwrap()
            .key
            .as_deref()
            == Some(key.as_str())));
        outage_max = outage_max.max(super::super::MAX_HOLD.with(|max| max.get()));
    }
    eprintln!("LOCAL LIVE COPY: normal-open attempt plus timing-seam open={migration:?}; S5 migrations=0; live_heads={live_heads}, ask_rows={}, inbox_rows={}, notice_rows={}, charge_rows={}, decision_candidates={decisions}, planned_heads={planned_heads}, pending_items_in_plans={planned_items}, five-run decision writer max={decision_max:?}, outage writer max={outage_max:?}",rows.0,rows.1,rows.2,rows.3);
    assert!(
        decision_max < std::time::Duration::from_millis(50),
        "decision hold {decision_max:?}"
    );
    assert!(
        outage_max < std::time::Duration::from_millis(50),
        "outage hold {outage_max:?}"
    );
}

#[test]
fn an_outage_notice_resolves_when_its_heads_receive_messages_on_another_runner() {
    let (_scratch, store) = store("outage-runner-left");
    runner(&store, "head-a", "session-a");
    let item = post(&store, "head-a", "old", 0);
    let content = content("urgent");
    let ids = store
        .scan_user_notice_outages(
            &[plan(&store, "head-a", OUTAGE_MS + 1)],
            OUTAGE_MS + 1,
            &content,
        )
        .unwrap();
    assert_eq!(ids.len(), 1);
    let notice = store.get_user_notice(ids[0]).unwrap().unwrap();
    assert_eq!(notice.key.as_deref(), Some("runner:thalamus"));

    // The person moves the head to another runner, where its message lands.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET runner_module='other-runner' WHERE agent_id='head-a'",
                [],
            )
        })
        .unwrap();
    let landed_at = OUTAGE_MS + 120_000;
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
                params![item, landed_at],
            )
        })
        .unwrap();
    for now in [landed_at, landed_at + OUTAGE_MS + 1, 20 * DAY] {
        assert!(store
            .scan_user_notice_outages(&[plan(&store, "head-a", now)], now, &content)
            .unwrap()
            .is_empty());
    }
    let row = store.get_user_notice(notice.id).unwrap().unwrap();
    assert!(
        row.resolved_at.is_some(),
        "head-a's messages land again on its new runner, but the notice still says messages aren't reaching {:?} (state {}, title {:?})",
        row.key,
        row.state,
        row.title
    );
}

#[test]
fn an_unmapped_outage_stays_open_until_every_affected_head_has_a_route_and_a_landing() {
    let (_scratch, store) = store("outage-one-head-no-route");
    runner(&store, "head-a", "session-a");
    runner(&store, "head-b", "session-b");
    let a = post(&store, "head-a", "old", 0);
    let b = post(&store, "head-b", "old", 0);
    let content = content("urgent");
    let raised_at = OUTAGE_MS + 1;
    let ids = store
        .scan_user_notice_outages(
            &[
                plan(&store, "head-a", raised_at),
                plan(&store, "head-b", raised_at),
            ],
            raised_at,
            &content,
        )
        .unwrap();
    assert_eq!(ids.len(), 1);
    let resolved_at = || store.get_user_notice(ids[0]).unwrap().unwrap().resolved_at;
    let landed_at = raised_at + 100;
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET runner_module='other-runner'",
                [],
            )?;
            c.execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
                params![a, landed_at],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_outages(&[], landed_at, &content)
        .unwrap()
        .is_empty());
    assert_eq!(resolved_at(), None, "a new route is not a landing");

    store.inbox_test_mark_not_live("head-b").unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=?2 WHERE item_id=?1",
                params![b, landed_at + 1],
            )
        })
        .unwrap();
    assert!(store
        .scan_user_notice_outages(&[], landed_at + 1, &content)
        .unwrap()
        .is_empty());
    assert_eq!(resolved_at(), None, "a landing is not a live residence");
}

/// A hired head on a runner counts toward that runner's outage like a project
/// head: its stuck messages raise the notice.
#[test]
fn a_hired_heads_stuck_messages_raise_the_runner_outage() {
    let (_scratch, store) = store("outage-hiree");
    runner(&store, "head-a", "session-a");
    store
        .with_board_write_for_test(|c| {
            c.execute("UPDATE agent SET role='hiree' WHERE agent_id='head-a'", [])
        })
        .unwrap();
    post(&store, "head-a", "old", 0);
    assert_eq!(store.user_notice_outage_heads().unwrap(), ["head-a"]);
    let now = OUTAGE_MS + 1;
    let ids = store
        .scan_user_notice_outages(&[plan(&store, "head-a", now)], now, &content("urgent"))
        .unwrap();
    assert_eq!(
        ids.len(),
        1,
        "a hired head's stuck messages raise no outage"
    );
    let notice = store.get_user_notice(ids[0]).unwrap().unwrap();
    assert_eq!(notice.key.as_deref(), Some("runner:thalamus"));
}
