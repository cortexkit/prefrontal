use std::sync::{mpsc, Mutex};
use std::time::Duration;

use rusqlite::functions::FunctionFlags;

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

#[path = "lifecycle_tests.rs"]
mod lifecycle;

const MODULE: &str = "aft";
const ANOTHER: &str = "other-provider";
const INSTANCE: &str = "one";
const NEXT: &str = "two";
const HEAD: &str = "10000000000000000000000000000001";
const OTHER_HEAD: &str = "10000000000000000000000000000002";
const WORKER: &str = "20000000000000000000000000000001";
const SIDEKICK: &str = "30000000000000000000000000000001";
const TASK: &str = "worker-task";
const SESSION: &str = "worker-session";
const OPENED: i64 = 1_000;
const FINISHED: i64 = 2_000;
const PRUNE_LIMIT: usize = 32;

fn open_store(scratch: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "awaited-work",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
}

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("awaited-work");
    let store = open_store(&scratch);
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
                    task_state,status_snapshot,time_created,time_updated,session_id,substrate)
                 VALUES ('{TASK}','parent','/worker','running','running',1,1,'{SESSION}','broca');
                 INSERT INTO session_scope (scope_ref,kind,harness,scope_epoch,agent_id,task_id,
                    bound_session,sidekick_session,created_at,updated_at)
                 VALUES ('{HEAD}','head','broca',1,'head',NULL,'head-session',NULL,1,1),
                        ('{OTHER_HEAD}','head','broca',1,'head-other',NULL,'other-session',NULL,1,1),
                         ('{WORKER}','worker','broca',1,NULL,'{TASK}','broca:{SESSION}',NULL,1,1),
                        ('{SIDEKICK}','worker','broca',1,NULL,NULL,'research','research',1,1);"
            ))
        })
        .unwrap();
    (scratch, store)
}

fn open_params(instance: &str, key: &str) -> OpenParams {
    OpenParams::new(instance, key, "original label")
}

fn sync_params(instance: &str, keys: &[&str]) -> SyncParams {
    SyncParams::new(instance, keys.iter().map(|key| (*key).into()).collect())
}

fn finish_params(instance: &str, key: &str) -> FinishParams {
    FinishParams::new(instance, key, Outcome::Failed, "original result text")
        .with_more("result locator")
}

fn progress_params(instance: &str, key: &str, text: &str) -> ProgressParams {
    ProgressParams::new(instance, key, text)
}

fn cancel_params(instance: &str, key: &str) -> CancelParams {
    CancelParams::new(instance, key)
}

fn open(store: &AlfonsoCoreStore, owner: &str, key: &str) -> Item {
    store
        .open_awaited_work(MODULE, Some(owner), &open_params(INSTANCE, key), OPENED)
        .unwrap()
        .unwrap()
        .item
}

fn sync(store: &AlfonsoCoreStore, module_id: &str, instance: &str, keys: &[&str]) -> SyncReply {
    store
        .sync_awaited_work(module_id, &sync_params(instance, keys), FINISHED)
        .unwrap()
        .unwrap()
}

fn refusal<T: std::fmt::Debug>(result: AwaitedWorkWrite<T>) -> Code {
    result.unwrap().unwrap_err().code
}

#[test]
fn owner_read_returns_only_its_open_work_across_modules() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    sync(&store, ANOTHER, INSTANCE, &[]);
    open(&store, HEAD, "head");
    open(&store, OTHER_HEAD, "other-head");
    open(&store, WORKER, "worker");
    open(&store, WORKER, "finished");
    store
        .finish_awaited_work(MODULE, &finish_params(INSTANCE, "finished"), FINISHED)
        .unwrap()
        .unwrap();
    let mut extra = open_params(INSTANCE, "another-worker-item");
    extra.label = "second label".into();
    let extra = extra.with_card_id("review-42");
    store
        .open_awaited_work(ANOTHER, Some(WORKER), &extra, OPENED + 1)
        .unwrap()
        .unwrap();

    assert_eq!(
        store
            .open_awaited_work_for_owner(AwaitedWorkOwner::Worker(TASK))
            .unwrap(),
        [
            OpenAwaitedWork {
                module: MODULE.into(),
                label: "original label".into(),
                opened_at_ms: OPENED,
                card_id: None,
            },
            OpenAwaitedWork {
                module: ANOTHER.into(),
                label: "second label".into(),
                opened_at_ms: OPENED + 1,
                card_id: Some("review-42".into()),
            },
        ]
    );
    assert_eq!(
        store
            .open_awaited_work_for_owner(AwaitedWorkOwner::Head(HEAD))
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .open_awaited_work_for_owner(AwaitedWorkOwner::Head(TASK))
        .unwrap()
        .is_empty());
}

#[test]
fn cap_is_per_owner_and_module_and_replay_keeps_original_item() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    sync(&store, ANOTHER, INSTANCE, &[]);

    let original = open(&store, HEAD, "first");
    for i in 1..32 {
        open(&store, HEAD, &format!("key-{i}"));
    }
    let mut replay = open_params(INSTANCE, "first");
    replay.label = "new label".into();
    assert_eq!(
        store
            .open_awaited_work(MODULE, Some(HEAD), &replay, OPENED + 1)
            .unwrap()
            .unwrap()
            .item,
        original
    );
    assert_eq!(
        refusal(store.open_awaited_work(
            MODULE,
            Some(HEAD),
            &open_params(INSTANCE, "overflow"),
            OPENED
        )),
        Code::TooManyOpen
    );
    assert_eq!(
        refusal(store.open_awaited_work(MODULE, Some(OTHER_HEAD), &replay, OPENED)),
        Code::KeyReused
    );
    open(&store, OTHER_HEAD, "different-owner");
    store
        .open_awaited_work(ANOTHER, Some(HEAD), &replay, OPENED)
        .unwrap()
        .unwrap();
    assert_eq!(store.list_awaited_work(MODULE).unwrap().items.len(), 33);
    assert_eq!(store.list_awaited_work(ANOTHER).unwrap().items.len(), 1);

    store
        .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "first"), FINISHED)
        .unwrap()
        .unwrap();
    assert_eq!(
        refusal(store.open_awaited_work(MODULE, Some(HEAD), &replay, FINISHED)),
        Code::KeyReused
    );
    open(&store, HEAD, "new-slot");
}

#[test]
fn open_checks_instance_then_scope_then_live_unclaimed_owner() {
    let (_scratch, store) = fixture();
    let request = open_params(INSTANCE, "same-key");
    let try_open = |scope| store.open_awaited_work(MODULE, scope, &request, OPENED);
    assert_eq!(refusal(try_open(None)), Code::SyncRequired);
    sync(&store, MODULE, INSTANCE, &[]);
    for scope in [None, Some("not-stored"), Some(SIDEKICK)] {
        assert_eq!(refusal(try_open(scope)), Code::NotOrchestratorSession);
    }
    open(&store, HEAD, "same-key");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE session_scope SET removed_at=2 WHERE scope_ref=?1",
                [HEAD],
            )
        })
        .unwrap();
    assert_eq!(refusal(try_open(Some(HEAD))), Code::SessionEnded);

    for state in ["completing", "completed", "cancelled"] {
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE manager_task SET task_state=?1 WHERE background_task_id=?2",
                    params![state, TASK],
                )
            })
            .unwrap();
        assert_eq!(
            refusal(try_open(Some(WORKER))),
            Code::SessionEnded,
            "{state}"
        );
    }
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='running' WHERE background_task_id=?1",
                [TASK],
            )
        })
        .unwrap();
    open(&store, WORKER, "revived");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='interrupt' WHERE background_task_id=?1",
                [TASK],
            )
        })
        .unwrap();
    open(&store, WORKER, "revivable");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET finalized_at=2 WHERE background_task_id=?1",
                [TASK],
            )
        })
        .unwrap();
    assert_eq!(refusal(try_open(Some(WORKER))), Code::SessionEnded);
}

#[test]
fn mutations_are_module_keyed_and_ended_replies_are_unchanged() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    sync(&store, ANOTHER, INSTANCE, &[]);
    let key = "checked";
    let initial = open(&store, WORKER, key);
    let finish = finish_params(INSTANCE, key);
    let cancel = cancel_params(INSTANCE, key);
    let progress = progress_params(INSTANCE, key, "new text");

    for (module, key) in [(ANOTHER, key), (MODULE, "not-opened")] {
        assert_eq!(
            refusal(store.finish_awaited_work(module, &finish_params(INSTANCE, key), FINISHED)),
            Code::UnknownKey
        );
        assert_eq!(
            refusal(store.progress_awaited_work(module, &progress_params(INSTANCE, key, "text"))),
            Code::UnknownKey
        );
        assert_eq!(
            refusal(store.cancel_awaited_work(module, &cancel_params(INSTANCE, key), FINISHED)),
            Code::UnknownKey
        );
    }
    assert_eq!(
        store
            .progress_awaited_work(MODULE, &progress_params(INSTANCE, key, "old text"))
            .unwrap()
            .unwrap()
            .item,
        initial
    );
    store
        .progress_awaited_work(MODULE, &progress)
        .unwrap()
        .unwrap();
    let staged: (i64, String) = store
        .with_read(|conn| {
            conn.query_row(
        "SELECT progress_seq, progress_text FROM awaited_work WHERE module_id=?1 AND work_key=?2",
        params![MODULE, key], |r| Ok((r.get(0)?, r.get(1)?)))
        })
        .unwrap();
    assert_eq!(staged, (1, "new text".into()));

    let ended = store
        .finish_awaited_work(MODULE, &finish, FINISHED)
        .unwrap()
        .unwrap();
    assert_eq!(
        (ended.item.state.clone(), ended.item.ended_at_ms),
        (ItemState::Failed, Some(FINISHED as u64))
    );
    assert_eq!(
        store
            .cancel_awaited_work(MODULE, &cancel, FINISHED + 1)
            .unwrap()
            .unwrap(),
        ended
    );
    assert_eq!(
        store
            .progress_awaited_work(MODULE, &progress)
            .unwrap()
            .unwrap(),
        ended
    );
    assert_eq!(
        store
            .finish_awaited_work(
                MODULE,
                &FinishParams::new(finish.instance, finish.key, Outcome::Done, "new summary")
                    .with_more("result locator"),
                FINISHED + 1
            )
            .unwrap()
            .unwrap(),
        ended
    );
    let body: (String, bool) = store.with_read(|conn| conn.query_row(
        "SELECT summary, progress_text IS NULL AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL
         FROM awaited_work WHERE module_id=?1 AND work_key=?2",
        params![MODULE,key], |r| Ok((r.get(0)?,r.get(1)?)))).unwrap();
    assert_eq!(body, ("original result text".into(), true));
}

#[test]
fn sync_reconciles_across_owners_and_all_mutations_reject_stale_instance() {
    let (_scratch, store) = fixture();
    assert!(store.list_awaited_work(MODULE).unwrap().items.is_empty());
    sync(&store, MODULE, INSTANCE, &[]);
    sync(&store, ANOTHER, INSTANCE, &[]);
    for (scope, key) in [(HEAD, "keep"), (WORKER, "omit"), (HEAD, "ended")] {
        open(&store, scope, key);
    }
    store
        .open_awaited_work(ANOTHER, Some(HEAD), &open_params(INSTANCE, "omit"), OPENED)
        .unwrap()
        .unwrap();
    store
        .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "ended"), FINISHED)
        .unwrap()
        .unwrap();

    assert_eq!(
        sync(&store, MODULE, NEXT, &["missing", "keep", "ended"]),
        SyncReply::new(vec!["omit".into()], vec!["missing".into(), "ended".into()])
    );
    assert_eq!(
        store.list_awaited_work(ANOTHER).unwrap().items[0].key,
        "omit"
    );
    assert_eq!(
        store.list_awaited_work(MODULE).unwrap().items[0].key,
        "keep"
    );
    assert_eq!(
        refusal(store.finish_awaited_work(MODULE, &finish_params(INSTANCE, "keep"), FINISHED)),
        Code::SyncRequired
    );
    assert_eq!(
        refusal(
            store.progress_awaited_work(MODULE, &progress_params(INSTANCE, "keep", "stale text"))
        ),
        Code::SyncRequired
    );
    assert_eq!(
        refusal(store.cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "keep"), FINISHED)),
        Code::SyncRequired
    );
    assert_eq!(
        refusal(store.cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "absent"), FINISHED)),
        Code::SyncRequired
    );
    assert_eq!(
        store
            .finish_awaited_work(MODULE, &finish_params(NEXT, "keep"), FINISHED)
            .unwrap()
            .unwrap()
            .item
            .state,
        ItemState::Failed
    );
}

#[test]
fn empty_sync_persists_instance_across_store_reopen() {
    let (scratch, store) = fixture();
    sync(&store, MODULE, NEXT, &[]);
    drop(store);

    let store = open_store(&scratch);
    assert_eq!(
        refusal(store.open_awaited_work(MODULE, Some(HEAD), &open_params(INSTANCE, "new"), OPENED)),
        Code::SyncRequired
    );
    let item = store
        .open_awaited_work(MODULE, Some(HEAD), &open_params(NEXT, "new"), OPENED)
        .unwrap()
        .unwrap()
        .item;
    assert_eq!(item.state, ItemState::Open);
}

fn run_open_sync_race(open_first: bool) {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    let edge = if open_first {
        "INSERT ON awaited_work"
    } else {
        "UPDATE ON awaited_work_instance"
    };
    let (wait_sql, release_sql) = hold_writer_at(&store, edge);
    let open = || store.open_awaited_work(MODULE, Some(HEAD), &open_params(INSTANCE, "K"), OPENED);
    let take_over = || sync(&store, MODULE, NEXT, &[]);
    let (open_reply, sync_reply) = if open_first {
        race_writers(wait_sql, release_sql, open, take_over)
    } else {
        let (synced, opened) = race_writers(wait_sql, release_sql, take_over, open);
        (opened, synced)
    };

    if open_first {
        assert_eq!(open_reply.unwrap().unwrap().item.state, ItemState::Open);
        assert_eq!(sync_reply.lost, ["K"]);
        let pending: bool = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT state='lost' AND ended_at_ms=?2 AND summary IS NOT NULL
                    AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL
             FROM awaited_work WHERE module_id=?1 AND work_key='K'",
                    params![MODULE, FINISHED],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert!(pending, "losing K queued a durable loss notice");
    } else {
        assert_eq!(refusal(open_reply), Code::SyncRequired);
        assert!(sync_reply.lost.is_empty());
        assert_eq!(
            refusal(store.cancel_awaited_work(MODULE, &cancel_params(NEXT, "K"), FINISHED)),
            Code::UnknownKey
        );
    }
    assert!(sync_reply.unknown.is_empty());
    assert!(store.list_awaited_work(MODULE).unwrap().items.is_empty());
}

fn hold_writer_at(store: &AlfonsoCoreStore, edge: &str) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (reached_sql, wait_sql) = mpsc::channel();
    let (release_sql, wait_release) = mpsc::channel();
    let wait_release = Mutex::new(wait_release);
    store
        .with_conn(|conn| {
            conn.create_scalar_function(
                "awaited_test_pause",
                0,
                FunctionFlags::SQLITE_UTF8,
                move |_| {
                    reached_sql.send(()).unwrap();
                    wait_release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .unwrap();
                    Ok(0i64)
                },
            )?;
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER awaited_test_gate BEFORE {edge}
            BEGIN SELECT awaited_test_pause(); END;"
            ))
        })
        .unwrap();

    (wait_sql, release_sql)
}

fn race_writers<A: Send, B: Send>(
    wait_sql: mpsc::Receiver<()>,
    release_sql: mpsc::Sender<()>,
    first: impl FnOnce() -> A + Send,
    second: impl FnOnce() -> B + Send,
) -> (A, B) {
    std::thread::scope(|threads| {
        // The first writer stops in its SQL statement, so the other call can
        // start while the first still holds the write transaction.
        let (starting, started) = mpsc::channel();
        let first = threads.spawn(first);
        wait_sql.recv_timeout(Duration::from_secs(10)).unwrap();
        let second = threads.spawn(move || {
            starting.send(()).unwrap();
            second()
        });
        started.recv_timeout(Duration::from_secs(10)).unwrap();
        release_sql.send(()).unwrap();
        (first.join().unwrap(), second.join().unwrap())
    })
}

#[test]
fn old_open_commits_before_sync_and_is_lost() {
    run_open_sync_race(true);
}

#[test]
fn new_sync_commits_before_open_and_refuses_stale_instance() {
    run_open_sync_race(false);
}

#[test]
fn sync_rolls_back_instance_if_queuing_losses_fails() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    let item = open(&store, HEAD, "must-stay-open");
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER stop_loss BEFORE UPDATE ON awaited_work WHEN NEW.state='lost'
         BEGIN SELECT RAISE(ABORT, 'test refuses loss'); END;",
            )
        })
        .unwrap();

    assert!(store
        .sync_awaited_work(MODULE, &sync_params(NEXT, &[]), FINISHED)
        .is_err());
    assert_eq!(store.list_awaited_work(MODULE).unwrap().items, [item]);
    assert_eq!(
        refusal(store.open_awaited_work(MODULE, Some(HEAD), &open_params(NEXT, "new"), OPENED)),
        Code::SyncRequired
    );
    open(&store, HEAD, "new");
}

#[test]
fn prune_keeps_paused_and_revivable_results_until_delivered_and_consumed() {
    let (_scratch, store) = fixture();
    let old = FINISHED + 31 * DELIVERED_RETENTION_MS;
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, WORKER, "held");
    store
        .finish_awaited_work(MODULE, &finish_params(INSTANCE, "held"), FINISHED)
        .unwrap()
        .unwrap();
    assert!(store
        .record_task_pause(TASK, "parent", "owner paused", None, FINISHED + 1)
        .unwrap());
    assert_eq!(
        store.prune_awaited_work(old, PRUNE_LIMIT).unwrap(),
        AwaitedWorkPrune::default()
    );
    assert_eq!(
        refusal(store.open_awaited_work(MODULE, Some(HEAD), &open_params(INSTANCE, "held"), old)),
        Code::KeyReused
    );

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task_pause SET resumed_at=?1 WHERE background_task_id=?2",
                params![old, TASK],
            )?;
            conn.execute(
                "UPDATE manager_task SET task_state='error' WHERE background_task_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.prune_awaited_work(old, PRUNE_LIMIT).unwrap(),
        AwaitedWorkPrune::default()
    );
    let pending: (String, String, Option<i64>) = store.with_read(|conn| conn.query_row(
        "SELECT summary, more, delivered_at_ms FROM awaited_work WHERE module_id=?1 AND work_key='held'",
        [MODULE], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))).unwrap();
    assert_eq!(
        pending,
        ("original result text".into(), "result locator".into(), None)
    );

    // Model a delivered result receipt after revival. A same-ms turn does
    // not consume it, and worker task activity or age does not stand in for a turn.
    store.with_conn(|conn| {
        conn.execute("UPDATE manager_task SET task_state='running', time_updated=?1 WHERE background_task_id=?2", params![old + 1000, TASK])?;
        conn.execute("UPDATE awaited_work SET delivered_at_ms=?2 WHERE module_id=?1 AND work_key='held'", params![MODULE, old])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store
            .acknowledge_awaited_work_turn(TASK, SESSION, old)
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .prune_awaited_work(old + DELIVERED_RETENTION_MS - 1, PRUNE_LIMIT)
            .unwrap(),
        AwaitedWorkPrune::default()
    );
    assert_eq!(
        store
            .prune_awaited_work(old + DELIVERED_RETENTION_MS, PRUNE_LIMIT)
            .unwrap(),
        AwaitedWorkPrune {
            cleared: 1,
            deleted: 0
        }
    );
    let retained: (String, Option<String>, Option<String>) = store
        .with_read(|conn| {
            conn.query_row(
        "SELECT label, summary, more FROM awaited_work WHERE module_id=?1 AND work_key='held'",
        [MODULE], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        })
        .unwrap();
    assert_eq!(retained, ("original label".into(), None, None));
    assert_eq!(
        store
            .acknowledge_awaited_work_turn(TASK, SESSION, old + 1)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .prune_awaited_work(old + DELIVERED_RETENTION_MS, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        1
    );
}

#[test]
fn prune_clears_text_then_releases_cancelled_and_retirement_dropped_keys() {
    let (scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, WORKER, "cancelled");
    open(&store, HEAD, "retired");
    open(&store, HEAD, "open-at-retirement");
    store
        .progress_awaited_work(
            MODULE,
            &progress_params(INSTANCE, "cancelled", "discard this"),
        )
        .unwrap()
        .unwrap();
    store
        .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "cancelled"), FINISHED)
        .unwrap()
        .unwrap();
    let retired = store
        .finish_awaited_work(MODULE, &finish_params(INSTANCE, "retired"), FINISHED)
        .unwrap()
        .unwrap();
    store.with_conn(|conn| {
        // Recovery data on a cancelled item expires one day after it ends,
        // since there is no result delivery to start the retention clock.
        conn.execute("UPDATE awaited_work SET request_json='{}', caller_directory='/recovery', rest_not_kept=1
                      WHERE module_id=?1 AND work_key='cancelled'", [MODULE])?;
        conn.execute("UPDATE session_scope SET removed_at=?2 WHERE scope_ref=?1", params![HEAD, FINISHED + 1])?;
        Ok(())
    }).unwrap();
    drop(store);
    let store = open_store(&scratch);

    let ended = store
        .finish_awaited_work(
            MODULE,
            &finish_params(INSTANCE, "open-at-retirement"),
            FINISHED + 2,
        )
        .unwrap()
        .unwrap()
        .item;
    assert_eq!(ended.state, ItemState::SessionEnded);
    assert_eq!(ended.ended_at_ms, Some((FINISHED + 1) as u64));
    assert_eq!(
        store
            .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "retired"), FINISHED + 2)
            .unwrap()
            .unwrap(),
        retired
    );
    let dropped: bool = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT result_dropped_at_ms=?2 AND delivered_at_ms IS NULL FROM awaited_work
         WHERE module_id=?1 AND work_key='retired'",
                params![MODULE, FINISHED + 1],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(dropped);

    assert_eq!(
        store
            .prune_awaited_work(FINISHED + DELIVERED_RETENTION_MS - 1, PRUNE_LIMIT)
            .unwrap(),
        AwaitedWorkPrune::default()
    );
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + DELIVERED_RETENTION_MS, PRUNE_LIMIT)
            .unwrap(),
        AwaitedWorkPrune {
            cleared: 2,
            deleted: 0
        }
    );
    let clean_rows = store.with_read(|conn| conn.query_row(
        "SELECT count(*) FROM awaited_work WHERE label='original label' AND progress_text IS NULL
         AND summary IS NULL AND more IS NULL AND request_json IS NULL AND caller_directory IS NULL AND rest_not_kept=0",
        [], |r| r.get::<_, i64>(0))).unwrap();
    assert_eq!(clean_rows, 3);
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + ITEM_RETENTION_MS - 1, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        0
    );
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + ITEM_RETENTION_MS, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        2
    );
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + ITEM_RETENTION_MS + 1, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        1
    );
}

#[test]
fn choosing_new_progress_and_cancel_never_displaces_a_prior_handoff() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, HEAD, "handoff");
    store
        .progress_awaited_work(MODULE, &progress_params(INSTANCE, "handoff", "handed text"))
        .unwrap()
        .unwrap();
    store.with_conn(|conn| conn.execute(
        "UPDATE awaited_work SET handed_progress_seq=progress_seq, handed_progress_text=progress_text,
             progress_text=NULL WHERE module_id=?1 AND work_key='handoff'", [MODULE])).unwrap();
    store
        .progress_awaited_work(
            MODULE,
            &progress_params(INSTANCE, "handoff", "staged later"),
        )
        .unwrap()
        .unwrap();
    store
        .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "handoff"), FINISHED)
        .unwrap()
        .unwrap();
    let slots: (i64, i64, String, Option<String>) = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT progress_seq, handed_progress_seq, handed_progress_text, progress_text
         FROM awaited_work WHERE module_id=?1 AND work_key='handoff'",
                [MODULE],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
        })
        .unwrap();
    assert_eq!(slots, (2, 1, "handed text".into(), None));
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + ITEM_RETENTION_MS, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        0
    );
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE awaited_work SET handed_progress_seq=NULL, handed_progress_text=NULL
         WHERE module_id=?1 AND work_key='handoff'",
                [MODULE],
            )
        })
        .unwrap();
    assert_eq!(
        store
            .prune_awaited_work(FINISHED + ITEM_RETENTION_MS, PRUNE_LIMIT)
            .unwrap()
            .deleted,
        1
    );
}
