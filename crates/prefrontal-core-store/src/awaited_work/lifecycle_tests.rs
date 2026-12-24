use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use prefrontal_core::manager::{
    store::{FinalizeDisposition, FinalizeLatchOutcome},
    task_record::FinalizationIntentSpec,
    ManagerTaskStore, TaskCasOutcome, TaskStateUpdate,
};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

use super::*;

const PAUSED: i64 = OPENED - 1;
const DELIVERED: i64 = FINISHED + 1;

#[derive(Clone, Copy, Debug)]
enum Claim {
    Ordinary,
    CompletedRun,
    OwnerPaused,
}

impl Claim {
    const ALL: [Self; 3] = [Self::Ordinary, Self::CompletedRun, Self::OwnerPaused];

    fn prepare(self, store: &AlfonsoCoreStore) -> i64 {
        if matches!(self, Self::OwnerPaused) {
            assert!(store
                .record_task_pause(TASK, "parent", "review", None, PAUSED)
                .unwrap());
        }
        store.get_task(TASK).unwrap().unwrap().row_version
    }

    fn try_at(
        self,
        store: &AlfonsoCoreStore,
        version: i64,
        watermark: i64,
    ) -> Result<TaskCasOutcome, String> {
        let update = TaskStateUpdate {
            task_state: Some("completing".into()),
            status_snapshot: Some("running".into()),
            completed_at: Some(DELIVERED + 100),
            ..Default::default()
        };
        let now = DELIVERED + 100;
        match self {
            Self::Ordinary => store
                .claim_completing(TASK, &update, version, watermark, now)
                .map_err(|e| e.to_string()),
            Self::CompletedRun => store
                .claim_completing_after_completed_run(TASK, &update, version, watermark, now)
                .map_err(|e| e.to_string()),
            Self::OwnerPaused => store
                .claim_owner_paused_completion(TASK, &update, version, watermark, PAUSED, "{}", now)
                .map_err(|e| e.to_string()),
        }
    }
}

fn assert_update_compiles_once(
    store: &AlfonsoCoreStore,
    table: &'static str,
    column: &'static str,
    execute: impl Fn(),
) {
    let compiles = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&compiles);
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(move |ctx: AuthContext<'_>| {
                if matches!(ctx.action, AuthAction::Update { table_name, column_name }
                    if table_name == table && column_name == column)
                {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                Authorization::Allow
            }))
        })
        .unwrap();
    // The authorizer runs when SQLite compiles the UPDATE, not when it runs it.
    execute();
    let first = compiles.load(Ordering::Relaxed);
    assert!(first > 0, "the first UPDATE must compile");
    for attempt in 2..=3 {
        execute();
        assert_eq!(
            compiles.load(Ordering::Relaxed),
            first,
            "attempt {attempt} recompiled the UPDATE of {table}.{column}"
        );
    }
}

#[test]
fn lost_completion_claims_reuse_the_prepared_update() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, WORKER, "still-open");
    let claim = Claim::Ordinary;
    let version = claim.prepare(&store);
    assert_update_compiles_once(&store, "manager_task", "completed_at", || {
        assert_eq!(
            claim.try_at(&store, version, FINISHED).unwrap(),
            TaskCasOutcome::Lost
        );
    });
}

#[test]
fn awaited_work_turn_acknowledgements_reuse_the_prepared_update() {
    let (_scratch, store) = fixture();
    assert_update_compiles_once(&store, "awaited_work", "result_consumed_at_ms", || {
        assert_eq!(
            store
                .acknowledge_awaited_work_turn(TASK, SESSION, FINISHED)
                .unwrap(),
            0
        );
    });
}

#[test]
fn gate_hold_token_tracks_only_this_workers_awaited_results() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, WORKER, "result");
    let token = || store.task_gate_hold_token(SESSION).unwrap().unwrap();
    let opened = token();
    store
        .finish_awaited_work(MODULE, &finish_params(INSTANCE, "result"), FINISHED)
        .unwrap()
        .unwrap();
    let finished = token();
    assert_ne!(opened, finished);

    open(&store, OTHER_HEAD, "unrelated");
    assert_eq!(finished, token());

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE awaited_work SET delivered_at_ms=?1 WHERE work_key='result'",
                [DELIVERED],
            )
        })
        .unwrap();
    let delivered = token();
    assert_ne!(finished, delivered);
    assert_eq!(
        store
            .acknowledge_awaited_work_turn(TASK, SESSION, DELIVERED + 1)
            .unwrap(),
        1
    );
    assert_ne!(delivered, token());
}

#[test]
fn each_completion_claim_and_open_serialize_in_both_orders() {
    for claim in Claim::ALL {
        for open_first in [true, false] {
            let (_scratch, store) = fixture();
            sync(&store, MODULE, INSTANCE, &[]);
            let version = claim.prepare(&store);
            let (wait, release) = hold_writer_at(
                &store,
                if open_first {
                    "INSERT ON awaited_work"
                } else {
                    "UPDATE OF task_state ON manager_task"
                },
            );
            let open = || {
                store.open_awaited_work(
                    MODULE,
                    Some(WORKER),
                    &open_params(INSTANCE, "race"),
                    OPENED,
                )
            };
            let complete = || claim.try_at(&store, version, FINISHED).unwrap();
            if open_first {
                let (item, result) = race_writers(wait, release, open, complete);
                assert_eq!(item.unwrap().unwrap().item.state, ItemState::Open);
                assert_eq!(result, TaskCasOutcome::Lost, "{claim:?}");
            } else {
                let (result, refused) = race_writers(wait, release, complete, open);
                assert!(
                    matches!(result, TaskCasOutcome::Applied { .. }),
                    "{claim:?}"
                );
                assert_eq!(refusal(refused), Code::SessionEnded);
                store.with_conn(|conn| {
                    conn.execute_batch("DROP TRIGGER temp.awaited_test_gate")?;
                    conn.execute("UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id=?1", [TASK])?;
                    Ok(())
                }).unwrap();
                let version = store.get_task(TASK).unwrap().unwrap().row_version;
                assert!(matches!(
                    store
                        .claim_follow_up(TASK, version, &prompt(SESSION), DELIVERED)
                        .unwrap(),
                    TaskCasOutcome::Applied { .. }
                ));
                assert_eq!(
                    store.get_task(TASK).unwrap().unwrap().session_id.as_deref(),
                    Some(SESSION)
                );
                assert_eq!(open().unwrap().unwrap().item.state, ItemState::Open);
            }
        }
    }
}

fn prompt(session: &str) -> FinalizationIntentSpec {
    FinalizationIntentSpec {
        effect_id: "owner-follow-up".into(),
        effect_type: "prompt_session".into(),
        target_session: Some(session.into()),
        owner_provider: "broca".into(),
        intent_epoch: 1,
        transport: None,
        payload_json: "{}".into(),
        next_reconcile_at: DELIVERED,
        reconcile_deadline: None,
    }
}

#[test]
fn each_claim_uses_its_decision_watermark_and_only_real_turns_consume_results() {
    for (claim, state) in
        Claim::ALL
            .into_iter()
            .zip([ItemState::Done, ItemState::Failed, ItemState::Lost])
    {
        let (_scratch, store) = fixture();
        sync(&store, MODULE, INSTANCE, &[]);
        let version = claim.prepare(&store);
        open(&store, WORKER, "result");
        assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
        if state == ItemState::Lost {
            assert_eq!(sync(&store, MODULE, NEXT, &[]).lost, ["result"]);
        } else {
            let mut params = finish_params(INSTANCE, "result");
            if state == ItemState::Done {
                params.outcome = Outcome::Done;
            }
            assert_eq!(
                store
                    .finish_awaited_work(MODULE, &params, FINISHED)
                    .unwrap()
                    .unwrap()
                    .item
                    .state,
                state
            );
        }
        assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
        assert_eq!(
            claim.try_at(&store, version, DELIVERED + 1).unwrap(),
            TaskCasOutcome::Lost
        );
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE awaited_work SET delivered_at_ms=?1 WHERE work_key='result'",
                    [DELIVERED],
                )
            })
            .unwrap();
        assert!(!store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
        assert_eq!(
            claim.try_at(&store, version, DELIVERED + 1).unwrap(),
            TaskCasOutcome::Lost,
            "a synthetic decision is not a turn: {claim:?}"
        );
        assert_eq!(
            store
                .acknowledge_awaited_work_turn(TASK, SESSION, DELIVERED)
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .acknowledge_awaited_work_turn(TASK, SESSION, DELIVERED + 1)
                .unwrap(),
            1
        );
        for watermark in [DELIVERED - 1, DELIVERED] {
            assert_eq!(
                claim.try_at(&store, version, watermark).unwrap(),
                TaskCasOutcome::Lost,
                "{claim:?} at {watermark}"
            );
        }
        assert!(
            matches!(
                claim.try_at(&store, version, DELIVERED + 1).unwrap(),
                TaskCasOutcome::Applied { .. }
            ),
            "{claim:?}"
        );
    }
}

#[test]
fn unavailable_runner_drops_late_results_only_with_a_winning_claim() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, WORKER, "pending");
    open(&store, WORKER, "landed");
    store
        .finish_awaited_work(MODULE, &finish_params(INSTANCE, "landed"), FINISHED)
        .unwrap()
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE awaited_work SET delivered_at_ms=?1 WHERE work_key='landed'",
                [DELIVERED],
            )
        })
        .unwrap();
    let version = Claim::Ordinary.prepare(&store);
    let update = TaskStateUpdate {
        task_state: Some("completing".into()),
        ..Default::default()
    };
    let claim = |row_version| {
        store
            .claim_completing_after_worker_runner_gone(
                TASK,
                &update,
                row_version,
                DELIVERED - 1,
                DELIVERED + 1,
            )
            .unwrap()
    };
    assert_eq!(claim(version - 1), (TaskCasOutcome::Lost, Vec::new()));
    assert!(store
        .worker_has_awaited_work_completion_hold(TASK, DELIVERED - 1)
        .unwrap());
    let (outcome, mut dropped) = claim(version);
    assert!(matches!(outcome, TaskCasOutcome::Applied { .. }));
    dropped.sort();
    assert_eq!(
        dropped,
        [format!("{MODULE}:landed"), format!("{MODULE}:pending")]
    );
    assert!(!store
        .worker_has_awaited_work_completion_hold(TASK, DELIVERED - 1)
        .unwrap());
    assert_eq!(claim(version), (TaskCasOutcome::Lost, Vec::new()));
}

#[test]
fn submission_skips_only_results_already_stranded_at_its_run_start() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    let run_start = FINISHED + 10 * 60_000;
    let now = run_start + 60 * 60_000;
    for (key, ended) in [
        ("stranded", FINISHED),
        ("fresh_at_start", FINISHED + 1),
        ("finished_in_run", run_start + 1),
    ] {
        open(&store, WORKER, key);
        store
            .finish_awaited_work(MODULE, &finish_params(INSTANCE, key), ended)
            .unwrap()
            .unwrap();
    }
    open(&store, WORKER, "still_open");
    let version = Claim::Ordinary.prepare(&store);
    let update = TaskStateUpdate {
        task_state: Some("completing".into()),
        ..Default::default()
    };
    let claim = |row_version| {
        store
            .claim_completing_after_worker_superseded_results(
                TASK,
                &update,
                row_version,
                now - 1,
                run_start,
                now,
            )
            .unwrap()
    };
    let read_dropped = || {
        store
            .with_read(|c| {
                let mut stmt = c.prepare(
                    "SELECT work_key FROM awaited_work WHERE result_dropped_at_ms IS NOT NULL",
                )?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };

    for key in ["still_open", "finished_in_run", "fresh_at_start"] {
        assert!(
            store
                .awaited_work_is_open_or_undelivered(TASK, Some(run_start))
                .unwrap(),
            "{key}"
        );
        assert_eq!(claim(version), (TaskCasOutcome::Lost, Vec::new()), "{key}");
        assert!(
            read_dropped().is_empty(),
            "a failed claim may not retire the old result"
        );
        store
            .with_conn(|c| c.execute("DELETE FROM awaited_work WHERE work_key=?1", [key]))
            .unwrap();
    }
    assert!(!store
        .awaited_work_is_open_or_undelivered(TASK, Some(run_start))
        .unwrap());
    assert!(store
        .awaited_work_is_open_or_undelivered(TASK, None)
        .unwrap());
    assert_eq!(claim(version - 1), (TaskCasOutcome::Lost, Vec::new()));
    assert!(read_dropped().is_empty());
    let (outcome, dropped) = claim(version);
    assert!(matches!(outcome, TaskCasOutcome::Applied { .. }));
    assert_eq!(dropped, [format!("{MODULE}:stranded")]);
    assert_eq!(read_dropped(), ["stranded"]);
}

#[test]
fn cancelling_open_work_releases_both_holds_even_when_worker_is_paused() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    let version = Claim::OwnerPaused.prepare(&store);
    open(&store, WORKER, "withdrawn");
    store
        .progress_awaited_work(
            MODULE,
            &progress_params(INSTANCE, "withdrawn", "discard me"),
        )
        .unwrap()
        .unwrap();
    assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
    assert_eq!(
        Claim::OwnerPaused
            .try_at(&store, version, FINISHED)
            .unwrap(),
        TaskCasOutcome::Lost
    );
    store
        .cancel_awaited_work(MODULE, &cancel_params(INSTANCE, "withdrawn"), FINISHED)
        .unwrap()
        .unwrap();
    assert!(store.is_task_paused(TASK).unwrap());
    assert!(!store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
    assert!(matches!(
        Claim::OwnerPaused
            .try_at(&store, version, FINISHED)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

#[test]
fn unreadable_awaited_work_cannot_complete_through_any_claim() {
    for claim in Claim::ALL {
        let (_scratch, store) = fixture();
        let version = claim.prepare(&store);
        store
            .with_conn(|conn| conn.execute_batch("DROP TABLE awaited_work"))
            .unwrap();
        assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).is_err());
        assert!(claim.try_at(&store, version, FINISHED).is_err());
        assert_eq!(
            store.get_task(TASK).unwrap().unwrap().task_state.as_deref(),
            Some("running")
        );
    }
}

#[test]
fn permanent_worker_ends_sweep_items_and_notices_before_restart() {
    for disposition in [
        Some(FinalizeDisposition::Accept),
        Some(FinalizeDisposition::Reject {
            notes: "not accepted".into(),
            demand: None,
        }),
        Some(FinalizeDisposition::Discard),
        None,
    ] {
        let (scratch, store) = fixture();
        sync(&store, MODULE, INSTANCE, &[]);
        open(&store, WORKER, "open");
        open(&store, WORKER, "result");
        open(&store, HEAD, "unrelated");
        store
            .progress_awaited_work(
                MODULE,
                &progress_params(INSTANCE, "open", "staged progress"),
            )
            .unwrap()
            .unwrap();
        store
            .finish_awaited_work(MODULE, &finish_params(INSTANCE, "result"), FINISHED)
            .unwrap()
            .unwrap();
        store.with_conn(|conn| conn.execute("UPDATE awaited_work SET handed_progress_seq=1,handed_progress_text='handed off' WHERE work_key IN ('open','result')", [])).unwrap();
        if let Some(disposition) = disposition {
            // The owner may close a revivable error without any delivery yet.
            terminalize(&store, "error", FINISHED);
            assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
            assert_eq!(
                store
                    .mark_finalized_if_terminal(TASK, disposition, DELIVERED)
                    .unwrap()
                    .outcome,
                FinalizeLatchOutcome::Latched
            );
        } else {
            terminalize(&store, "cancelled", DELIVERED);
        }
        drop(store);
        let store = open_store(&scratch);
        assert_eq!(
            refusal(store.open_awaited_work(
                MODULE,
                Some(WORKER),
                &open_params(INSTANCE, "too-late"),
                DELIVERED + 1
            )),
            Code::SessionEnded
        );
        let ended = store
            .finish_awaited_work(MODULE, &finish_params(INSTANCE, "open"), DELIVERED + 1)
            .unwrap()
            .unwrap()
            .item;
        assert_eq!(ended.state, ItemState::SessionEnded);
        assert_eq!(ended.ended_at_ms, Some(DELIVERED as u64));
        let rows: (i64, i64) = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT sum(progress_text IS NOT NULL OR handed_progress_seq IS NOT NULL),
                    sum(result_dropped_at_ms=?1 AND delivered_at_ms IS NULL)
               FROM awaited_work WHERE owner_kind='worker' AND owner_id=?2",
                    params![DELIVERED, TASK],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(
            rows,
            (0, 1),
            "all progress is dropped, and the finished result was never delivered"
        );
        assert_eq!(
            store.list_awaited_work(MODULE).unwrap().items[0].key,
            "unrelated"
        );
    }
}

fn terminalize(store: &AlfonsoCoreStore, state: &str, at: i64) {
    let version = store.get_task(TASK).unwrap().unwrap().row_version;
    let update = TaskStateUpdate {
        task_state: Some(state.into()),
        status_snapshot: Some(state.into()),
        terminal_reason: Some(
            match state {
                "interrupt" => "host_interrupted",
                _ => "owner_action",
            }
            .into(),
        ),
        recovery_state: Some("terminal".into()),
        completed_at: Some(at),
        ..Default::default()
    };
    assert!(matches!(
        store
            .terminalize_with_intents(TASK, &update, version, &[], false, false, at)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

#[test]
fn owner_end_rolls_back_when_the_sweep_fails() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    open(&store, HEAD, "head-item");
    open(&store, WORKER, "worker-item");
    terminalize(&store, "interrupt", FINISHED);
    store.with_conn(|conn| conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_sweep BEFORE UPDATE ON awaited_work WHEN NEW.state='session_ended'
         BEGIN SELECT RAISE(ABORT, 'cannot end item'); END;",
    )).unwrap();
    assert!(store
        .mark_finalized_if_terminal(TASK, FinalizeDisposition::Discard, DELIVERED)
        .is_err());
    assert!(store
        .get_task(TASK)
        .unwrap()
        .unwrap()
        .finalized_at
        .is_none());
    assert!(store
        .with_conn(|conn| conn.execute(
            "UPDATE session_scope SET removed_at=?2 WHERE scope_ref=?1",
            params![HEAD, DELIVERED]
        ))
        .is_err());
    assert_eq!(store.list_awaited_work(MODULE).unwrap().items.len(), 2);
    assert_eq!(open(&store, HEAD, "still-live").state, ItemState::Open);
    assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
}

#[test]
fn worker_session_move_and_ended_epoch_recovery_keep_open_work() {
    let (_scratch, store) = fixture();
    sync(&store, MODULE, INSTANCE, &[]);
    let original = open(&store, WORKER, "keep");
    let version = store.get_task(TASK).unwrap().unwrap().row_version;
    assert!(matches!(
        store
            .replace_running_task_session(
                TASK,
                version,
                SESSION,
                "{}",
                "{}",
                &prompt("new-session"),
                FINISHED
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert_eq!(
        store.get_task(TASK).unwrap().unwrap().session_id.as_deref(),
        Some("new-session")
    );
    assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
    let epoch = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT scope_epoch FROM session_scope WHERE scope_ref=?1",
                [WORKER],
                |r| crate::sql_int::get::<u64>(r, 0),
            )
        })
        .unwrap();
    assert_eq!(
        store.recover_ended_worker_scope(WORKER, epoch).unwrap(),
        Some(epoch + 1)
    );
    assert_eq!(store.list_awaited_work(MODULE).unwrap().items, [original]);
    assert!(store.awaited_work_holds_reminders(TASK, DELIVERED).unwrap());
}
