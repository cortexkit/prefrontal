use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::params;

fn fixture() -> crate::AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("inbox-scheduler-scan");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-scheduler-scan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn insert(store: &crate::AlfonsoCoreStore, target: &str, sender: &str, key: &str) -> String {
    store
        .inbox_insert(
            &InboxContext::core(sender, Attention::Wake),
            &InboxTarget::Head(target.into()),
            &Notice::new(key, Content::text(key), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

#[test]
fn activity_unknown_probe_starts_from_blocks_and_clears_only_matching_epochs() {
    let store = fixture();
    let old = insert(&store, "head", "sender", "old");
    let newer = insert(&store, "head", "sender", "newer");
    let busy = insert(&store, "head", "sender", "busy");
    let other = insert(&store, "other", "sender", "other");
    store.with_conn(|c| {
        let details = c.prepare(&format!("EXPLAIN QUERY PLAN {}", head_activity::UNKNOWN_ACTIVITY_ITEMS))?
            .query_map(params!["head", "head", 1], |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(details.iter().any(|d| d.contains("SEARCH b USING COVERING INDEX inbox_claim_block_activity_unknown_epoch (residence_epoch<?)")), "{details:?}");
        assert!(!details.iter().any(|d| d.contains("SCAN b")), "{details:?}");
        assert!(details.iter().any(|d| d.contains("SEARCH i USING INDEX sqlite_autoindex_inbox_item_1")), "{details:?}");
        assert!(!details.iter().any(|d| d.contains("inbox_item_due")), "{details:?}");
        for (id, kind, epoch) in [(&old, "activity_unknown", 1), (&newer, "activity_unknown", 2), (&busy, "busy", 1), (&other, "activity_unknown", 1)] {
            c.execute("INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms) VALUES(?1,?2,?3,1)", params![id, kind, epoch])?;
        }
        let mut query = c.prepare(head_activity::UNKNOWN_ACTIVITY_ITEMS)?;
        let ids = query.query_map(params!["head", "head", 1], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(ids, vec![old.clone()]);
        assert_eq!(query.get_status(rusqlite::StatementStatus::FullscanStep), 0);
        Ok(())
    }).unwrap();
    let head = InboxTarget::Head("head".into());
    store.inbox_clear_head_activity_unknown(&head, 1).unwrap();
    store
        .with_read(|c| {
            let ids = c
                .prepare("SELECT item_id FROM inbox_claim_block ORDER BY item_id")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(!ids.contains(&old));
            for id in [&newer, &busy, &other] {
                assert!(ids.contains(id));
            }
            Ok(())
        })
        .unwrap();
    store.inbox_clear_head_activity_unknown(&head, 2).unwrap();
    store.inbox_clear_head_activity_unknown(&head, 2).unwrap();
}

/// The scheduler asks this after every pass, so it may never visit the whole
/// message history of the heads.
#[test]
fn account_wait_clocks_start_from_blocks_and_not_from_the_messages() {
    let store = fixture();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    scan::CONTINUATION_BLOCKS_SQL
                ))?
                .query_map(params![1, 2, "family"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for step in [
                "SEARCH b USING INDEX inbox_claim_block_retry_clock (retry_at_ms>? AND retry_at_ms<?)",
                "SEARCH b USING INDEX inbox_claim_block_busy_clock (created_at_ms>? AND created_at_ms<?)",
            ] {
                assert!(plan.iter().any(|line| line == step), "{step}: {plan:?}");
            }
            assert!(
                plan.iter()
                    .filter(|line| line.contains(" i "))
                    .all(|line| line.contains("sqlite_autoindex_inbox_item_1 (item_id=?)")),
                "{plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn scheduler_claim_block_clocks_seek_only_relevant_holds() {
    let store = fixture();
    store.with_read(|c| {
        for (sql, index) in [
            ("SELECT created_at_ms+60000 FROM inbox_claim_block WHERE kind='busy' AND residence_epoch IS NOT NULL AND created_at_ms>?1 AND created_at_ms<=?2", "inbox_claim_block_busy_clock"),
            ("SELECT retry_at_ms FROM inbox_claim_block WHERE retry_at_ms>?1 AND retry_at_ms<=?2", "inbox_claim_block_retry_clock"),
        ] {
            let details = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(params![0, 100], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(details.iter().any(|d| d.contains(&format!("SEARCH inbox_claim_block USING COVERING INDEX {index}"))), "{details:?}");
            assert!(!details.iter().any(|d| d.starts_with("SCAN inbox_claim_block")), "{details:?}");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn last_landed_seeks_covering_sender_index_and_keeps_sender_target_boundaries() {
    let store = fixture();
    let head = InboxTarget::Head("head".into());
    assert_eq!(
        store.inbox_last_landed_ms(&head, "core", "sender").unwrap(),
        None
    );
    for (target, sender, key, state, at) in [
        ("head", "sender", "latest", "landed", Some(30)),
        ("head", "sender", "older", "landed", Some(10)),
        ("head", "sender", "null", "landed", None),
        ("head", "sender", "retired", "retired", Some(100)),
        ("other", "sender", "other-target", "landed", Some(200)),
        ("head", "other-sender", "other-sender", "landed", Some(300)),
    ] {
        let id = insert(&store, target, sender, key);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_item SET state=?2, terminal_at_ms=?3 WHERE item_id=?1",
                    params![id, state, at],
                )
                .map(|_| ())
            })
            .unwrap();
    }
    assert_eq!(
        store.inbox_last_landed_ms(&head, "core", "sender").unwrap(),
        Some(30)
    );
    store
        .with_read(|c| {
            let details = c
                .prepare(&format!("EXPLAIN QUERY PLAN {}", scan::LAST_LANDED_SQL))?
                .query_map(params!["core", "sender", "head", "head"], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("COVERING INDEX inbox_item_sender")),
                "{details:?}"
            );
            // A covering index alone need not make MAX a seek. SQLite emits a
            // jump past the loop after its first aggregate step for this shape.
            let opcodes = c
                .prepare(&format!("EXPLAIN {}", scan::LAST_LANDED_SQL))?
                .query_map(params!["core", "sender", "head", "head"], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let agg = opcodes
                .iter()
                .position(|(_, op, _)| op == "AggStep")
                .unwrap();
            assert_eq!(opcodes[agg + 1].1, "Goto", "{opcodes:?}");
            assert!(opcodes[agg + 1].2 > opcodes[agg + 2].0, "{opcodes:?}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn scheduler_revision_observes_commits_without_waiting_for_the_writer() {
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    let store = Arc::new(fixture());
    let initial = store.inbox_scheduler_revision().unwrap();
    assert_eq!(store.inbox_scheduler_revision().unwrap(), initial);
    let id = insert(&store, "head", "sender", "revision");
    let inserted = store.inbox_scheduler_revision().unwrap();
    assert_ne!(inserted, initial);
    store.with_conn(|c| c.execute("INSERT INTO inbox_claim_block(item_id,kind,retry_at_ms,created_at_ms) VALUES(?1,'backoff',110,1)", [&id]).map(|_| ())).unwrap();
    let blocked = store.inbox_scheduler_revision().unwrap();
    assert_ne!(blocked, inserted);
    let path = store
        .with_read(|c| Ok(c.path().unwrap().to_owned()))
        .unwrap();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute("UPDATE inbox_claim_block SET retry_at_ms=0", [])
        .unwrap();
    let external = store.inbox_scheduler_revision().unwrap();
    assert_ne!(
        external, blocked,
        "external retry changes must invalidate a cached pass"
    );
    assert_eq!(store.inbox_scheduler_revision().unwrap(), external);

    let (entered, held) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let writer_store = store.clone();
    let writer = std::thread::spawn(move || {
        writer_store
            .with_conn(|_| {
                entered.send(()).unwrap();
                resume.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    held.recv().unwrap();
    let (sent, revision) = mpsc::channel();
    let reader = std::thread::spawn(move || sent.send(store.inbox_scheduler_revision()).unwrap());
    let result = revision.recv_timeout(Duration::from_secs(1));
    release.send(()).unwrap();
    writer.join().unwrap();
    reader.join().unwrap();
    assert_eq!(
        result
            .expect("revision reads must not wait for the writer")
            .unwrap(),
        external
    );
}

#[test]
fn coalescing_guard_tracks_deadlines_not_retained_sending_history() {
    let store = fixture();
    store.with_conn(|c| c.execute(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
         VALUES('inbox-clock','send-clock','head','head','wake','opencode','{}',1,'prompt','claimed',100)", []
    ).map(|_| ())).unwrap();
    assert!(store
        .inbox_scheduler_has_timed_work(60_099, 60_100)
        .unwrap());
    assert!(!store
        .inbox_scheduler_has_timed_work(60_100, 62_100)
        .unwrap());
    store
        .with_conn(|c| {
            c.execute("UPDATE inbox_attempt SET phase='sending'", [])
                .map(|_| ())
        })
        .unwrap();
    assert!(!store
        .inbox_scheduler_has_timed_work(60_099, 60_100)
        .unwrap());

    let id = insert(&store, "head", "sender", "unconfirmed");
    store.with_conn(|c| {
        c.execute("UPDATE inbox_item SET state='unconfirmed',attempt_id='inbox-clock' WHERE item_id=?1", [&id])?;
        c.execute("UPDATE inbox_attempt SET phase='settled',settled_at_ms=100", [])?;
        Ok(())
    }).unwrap();
    assert!(store
        .inbox_scheduler_has_timed_work(3_600_099, 3_600_100)
        .unwrap());
    assert!(!store
        .inbox_scheduler_has_timed_work(3_600_100, 3_602_100)
        .unwrap());

    store.with_conn(|c| c.execute("INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms) VALUES('user_agent','head',100,1,1)", []).map(|_| ())).unwrap();
    assert!(store.inbox_scheduler_has_timed_work(99, 100).unwrap());
    assert!(!store.inbox_scheduler_has_timed_work(100, 102).unwrap());
    store.with_conn(|c| c.execute("INSERT INTO inbox_claim_block(item_id,kind,retry_at_ms,created_at_ms) VALUES(?1,'backoff',110,1)", [&id]).map(|_| ())).unwrap();
    assert!(store.inbox_scheduler_has_timed_work(109, 110).unwrap());
    assert!(!store.inbox_scheduler_has_timed_work(110, 112).unwrap());
    store.with_conn(|c| c.execute("UPDATE inbox_claim_block SET kind='busy',retry_at_ms=NULL,residence_epoch=1,created_at_ms=10", []).map(|_| ())).unwrap();
    assert!(store
        .inbox_scheduler_has_timed_work(60_009, 60_010)
        .unwrap());
    assert!(!store
        .inbox_scheduler_has_timed_work(60_010, 62_010)
        .unwrap());
}
