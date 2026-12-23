//! Inbox reads over a head whose lineage holds thousands of finished worker
//! tasks: list page reads and single-item ownership checks.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use rusqlite::{params, Connection, OpenFlags};

use super::{inbox_listable_items_sql, InboxReadOutcome};
use crate::AlfonsoCoreStore;

const HEAD: &str = "head-a";
const FINISHED: usize = 2_000;

/// Pages a fresh read-only connection misses while reading every listable
/// item id for `HEAD`.
fn cold_listing_misses(db: &std::path::Path) -> (Vec<String>, i32) {
    let c = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    c.pragma_update(None, "mmap_size", 0).unwrap();
    c.query_row("SELECT name FROM sqlite_schema LIMIT 1", [], |_| Ok(()))
        .unwrap();
    let misses = || {
        let (mut value, mut high) = (0, 0);
        // The connection stays alive and both counters point to writable stack slots.
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    c.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut value,
                    &mut high,
                    0,
                )
            },
            rusqlite::ffi::SQLITE_OK,
        );
        value
    };
    let before = misses();
    let mut ids = c
        .prepare(inbox_listable_items_sql())
        .unwrap()
        .query_map([HEAD], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    ids.sort();
    (ids, misses() - before)
}

fn item(
    c: &Connection,
    id: &str,
    target: (&str, &str),
    state: &str,
    landing: Option<&str>,
    read_at: Option<i64>,
    at: i64,
) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
             idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state,landing_kind,
             read_at_ms,terminal_at_ms)
         VALUES(?1,'core','test',?2,?3,'ask_answer',?1,
             json_object('idempotency_key',?1,'attention','wake','deliver_after_ms',1,
                 'content',json_object('text',printf('%0600d',0))),
             'wake',1,?4,?5,?6,?7,CASE WHEN ?5='landed' THEN ?4 END)",
        params![id, target.0, target.1, at, state, landing, read_at],
    )?;
    Ok(())
}

/// `HEAD` with `FINISHED` finished worker tasks, one landed delivery each,
/// plus one running task. Another head owns one more task.
fn seed(store: &AlfonsoCoreStore) {
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            for (scope, agent) in [(1, HEAD), (2, "head-b")] {
                tx.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
                     VALUES(?1,'head',1,'broca',?2,0,0)",
                    params![format!("{scope:032x}"), agent],
                )?;
            }
            let task = |n: usize, parent: i64, finished: bool| -> rusqlite::Result<String> {
                let id = format!("task-{n:05}");
                tx.execute(
                    "INSERT INTO manager_task(background_task_id,prompt,status_snapshot,terminal_reason,time_created,time_updated)
                     VALUES(?1,'brief','{}',?2,?3,?3)",
                    params![id, finished.then_some("completed"), n as i64],
                )?;
                tx.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,parent_ref,removed_at,created_at,updated_at)
                     VALUES(?1,'worker',1,'broca',?2,?3,?4,?5,?5)",
                    params![
                        format!("{:032x}", 1_000 + n),
                        id,
                        format!("{parent:032x}"),
                        finished.then_some(n as i64),
                        n as i64
                    ],
                )?;
                Ok(id)
            };
            for n in 0..FINISHED {
                let id = task(n, 1, true)?;
                item(&tx, &format!("{id}-delivered"), ("worker", &id), "landed", Some("body"), None, n as i64)?;
            }
            let running = task(FINISHED, 1, false)?;
            let at = FINISHED as i64;
            item(&tx, "running-pending", ("worker", &running), "pending", None, None, at + 1)?;
            item(&tx, "running-summary", ("worker", &running), "landed", Some("summary"), None, at + 2)?;
            item(&tx, "running-summary-read", ("worker", &running), "landed", Some("summary"), Some(at), at + 3)?;
            item(&tx, "head-pending", ("head", HEAD), "pending", None, None, at + 4)?;
            let other = task(FINISHED + 1, 2, false)?;
            item(&tx, "other-head-pending", ("worker", &other), "pending", None, None, at + 5)?;
            tx.commit()
        })
        .unwrap();
}

#[test]
fn listing_a_long_lineage_reads_no_task_row() {
    let scratch = crate::ScratchDir::new("inbox-listing-lineage");
    let db = scratch.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-listing",
        db.to_string_lossy(),
    ))
    .unwrap();
    seed(&store);

    let listing = store.inbox_listing(HEAD, 10_000_000).unwrap();
    let listed = listing
        .entries
        .iter()
        .map(|entry| entry.item.item_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        listed,
        ["running-pending", "running-summary", "head-pending"]
    );
    assert!(store.inbox_reads_task(HEAD, "task-00000").unwrap());
    assert!(store
        .inbox_reads_task(HEAD, &format!("task-{FINISHED:05}"))
        .unwrap());
    // Another head's task, an unknown id and the head itself are not readable tasks.
    for task in [
        format!("task-{:05}", FINISHED + 1),
        "no-such-task".into(),
        HEAD.into(),
    ] {
        assert!(!store.inbox_reads_task(HEAD, &task).unwrap(), "{task}");
    }

    // Widen every task row ahead of `time_created`, as long briefs and
    // snapshots do on a live store. The listing must not read those rows,
    // so its page count stays the same and stays below one page per task.
    store.prepare_deferred_migration_indexes().unwrap();
    let (narrow_ids, narrow) = cold_listing_misses(&db);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET prompt=printf('%011000d',0),
                     status_snapshot=json_object('pad',printf('%04000d',0))",
                [],
            )
        })
        .unwrap();
    let (wide_ids, wide) = cold_listing_misses(&db);
    assert_eq!(wide_ids, narrow_ids);
    assert_eq!(
        wide, narrow,
        "the listing read task rows: {narrow} pages before widening, {wide} after"
    );
    assert!(
        (wide as usize) < FINISHED,
        "{wide} page misses for a lineage of {FINISHED} finished tasks"
    );
    drop(store);
    drop(scratch);
}

fn seed_read_lineage(store: &AlfonsoCoreStore) {
    use crate::agent_registry::AgentRole;

    store
        .seed_board_boot_agent_for_tests(HEAD, "home", AgentRole::Head)
        .unwrap();
    store
        .seed_board_boot_agent_for_tests("head-b", "away", AgentRole::Head)
        .unwrap();
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            for (scope, agent) in [(1, HEAD), (2, "head-b")] {
                tx.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
                     VALUES(?1,'head',1,'broca',?2,0,0)",
                    params![format!("{scope:032x}"), agent],
                )?;
            }
            let mut scope = 1_000_u64;
            let mut task = |id: &str,
                            parent_session: &str,
                            parent_scope: Option<u64>,
                            at: i64|
             -> rusqlite::Result<()> {
                tx.execute(
                    "INSERT INTO manager_task(background_task_id,parent_session_id,prompt,status_snapshot,
                         terminal_reason,time_created,time_updated)
                     VALUES(?1,?2,'brief','{}','completed',?3,?3)",
                    params![id, parent_session, at],
                )?;
                if let Some(parent) = parent_scope {
                    scope += 1;
                    tx.execute(
                        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,parent_ref,
                             removed_at,created_at,updated_at)
                         VALUES(?1,'worker',1,'broca',?2,?3,?4,?4,?4)",
                        params![format!("{scope:032x}"), id, format!("{parent:032x}"), at],
                    )?;
                }
                Ok(())
            };
            for n in 0..FINISHED {
                let parent = (n % 3 == 0).then_some(1);
                task(&format!("retained-{n:05}"), "home", parent, n as i64)?;
            }
            let at = FINISHED as i64;
            task("task-scoped", "home", Some(1), at)?;
            task("task-direct", "home", None, at + 1)?;
            // The old direct parent still names HEAD, but the retained worker
            // scope has moved to another head and must win over that fallback.
            task("task-moved", "home", Some(2), at + 2)?;
            task("task-other", "away", Some(2), at + 3)?;
            drop(task);
            for (id, target) in [
                ("scoped", ("worker", "task-scoped")),
                ("direct", ("worker", "task-direct")),
                ("moved", ("worker", "task-moved")),
                ("head", ("head", HEAD)),
                ("other", ("worker", "task-other")),
            ] {
                item(&tx, id, target, "pending", None, None, at + 4)?;
            }
            tx.execute(
                "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
                 VALUES('user_agent',?1,10000,1,1)",
                [HEAD],
            )?;
            tx.commit()
        })
        .unwrap();
}

fn stamp(store: &AlfonsoCoreStore, id: &str) -> Option<i64> {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT read_at_ms FROM inbox_item WHERE item_id=?1",
                [id],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[test]
fn single_item_reads_use_point_ownership_and_keep_dnd_and_stamps() {
    let scratch = crate::ScratchDir::new("inbox-read-lineage");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-read-lineage",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    seed_read_lineage(&store);

    let ticks = Arc::new(AtomicUsize::new(0));
    store
        .with_conn_mut(|c| {
            let ticks = Arc::clone(&ticks);
            c.progress_handler(
                1_000,
                Some(move || {
                    ticks.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )?;
            Ok(())
        })
        .unwrap();
    let outcomes = ["scoped", "direct", "moved", "head", "missing", "other"]
        .map(|id| store.inbox_read_item(HEAD, id, 100).unwrap());
    store
        .with_conn_mut(|c| {
            c.progress_handler(0, None::<fn() -> bool>)?;
            Ok(())
        })
        .unwrap();

    assert!(
        matches!(&outcomes[0], InboxReadOutcome::Read { item, .. } if item.read_at_ms == Some(100))
    );
    assert!(
        matches!(&outcomes[1], InboxReadOutcome::Read { item, .. } if item.read_at_ms == Some(100))
    );
    assert!(matches!(&outcomes[2], InboxReadOutcome::NotFound));
    assert!(matches!(&outcomes[3], InboxReadOutcome::HeldByUserDnd));
    assert!(matches!(&outcomes[4], InboxReadOutcome::NotFound));
    assert!(matches!(&outcomes[5], InboxReadOutcome::NotFound));
    assert_eq!(stamp(&store, "moved"), None);
    assert_eq!(stamp(&store, "other"), None);
    assert_eq!(stamp(&store, "head"), None, "DND refusal writes no stamp");
    assert!(
        ticks.load(Ordering::Relaxed) < 20,
        "six point reads used {} thousand VM steps for {FINISHED} retained tasks",
        ticks.load(Ordering::Relaxed)
    );

    for (task, expected) in [
        ("task-scoped", true),
        ("task-direct", true),
        ("task-moved", false),
        ("task-other", false),
        ("task-missing", false),
    ] {
        assert_eq!(
            store.inbox_reads_task(HEAD, task).unwrap(),
            expected,
            "{task}"
        );
    }

    store
        .with_conn(|c| c.execute("DELETE FROM inbox_dnd_layer", []))
        .unwrap();
    assert!(matches!(
        store.inbox_read_item(HEAD, "head", 200).unwrap(),
        InboxReadOutcome::Read { item, .. } if item.read_at_ms == Some(200)
    ));
    assert!(matches!(
        store.inbox_read_item(HEAD, "scoped", 300).unwrap(),
        InboxReadOutcome::Read { item, .. } if item.read_at_ms == Some(100)
    ));
    assert_eq!(
        stamp(&store, "scoped"),
        Some(100),
        "the first read stamp is retained"
    );
}
