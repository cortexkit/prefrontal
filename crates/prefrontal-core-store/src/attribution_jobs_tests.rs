use super::*;
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::{
    ManagerTaskStore, RecordTaskInput, TaskCasOutcome, TaskStateUpdate,
};

#[test]
fn status_tokens_cover_worker_seat_and_sidekick_stores() {
    use JobStatus::{Failed, Stopped, Succeeded};
    for (state, reason, expected) in [
        ("pending", None, None),
        ("starting", None, None),
        ("running", None, None),
        ("completing", None, None),
        ("detached_pending", None, None),
        ("detached_running", None, None),
        ("completed", None, Some(Succeeded)),
        ("error", None, Some(Failed)),
        ("cancelled", None, Some(Stopped)),
        ("interrupt", None, Some(Failed)),
        ("interrupt", Some("owner_pause"), Some(Stopped)),
        ("interrupt", Some("owner_stop"), Some(Stopped)),
        ("interrupt", Some("owner_abort"), Some(Stopped)),
        ("interrupt", Some("cancelled"), Some(Stopped)),
        ("interrupt", Some("canceled"), Some(Stopped)),
        ("interrupt", Some("host_interrupted"), Some(Failed)),
        ("interrupt", Some("broca_interrupted"), Some(Failed)),
        ("prepared", None, None),
        ("sent", None, None),
        ("canceling", None, None),
        ("replied", None, Some(Succeeded)),
        ("failed", None, Some(Failed)),
        ("superseded", None, Some(Stopped)),
        ("dead", None, Some(Failed)),
        ("canceled", None, Some(Stopped)),
        ("settled", None, Some(Succeeded)),
        ("answered", None, Some(Succeeded)),
        ("lost", None, Some(Failed)),
        ("timed_out", None, Some(Failed)),
        ("timeout", None, Some(Failed)),
        ("interrupted", None, None),
        ("open", None, None),
        ("done", None, Some(Succeeded)),
        ("session_ended", None, Some(Stopped)),
        ("owner_stop", None, Some(Stopped)),
    ] {
        assert_eq!(status(state, reason), expected, "{state}/{reason:?}");
    }
}

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("attribution-jobs");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "jobs",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn job_facts(store: &AlfonsoCoreStore, kind: JobKind, id: &str) -> Vec<Fact> {
    store
        .attribution_read_with_job_facts(0, 1000, true)
        .unwrap()
        .facts
        .into_iter()
        .filter(|fact| fact.subject == subject(kind, id))
        .collect()
}

fn assert_end(store: &AlfonsoCoreStore, kind: JobKind, id: &str, outcome: JobStatus, now: i64) {
    let facts = job_facts(store, kind, id);
    assert_eq!(facts.len(), 2, "{id}: {facts:?}");
    assert!(facts[0].started_at_ms.is_some());
    assert_eq!(facts[0].ended_at_ms, None);
    assert_eq!(facts[0].status, None);
    assert_eq!(facts[1].supersedes.as_ref(), Some(&facts[0].fact_id));
    assert_eq!(facts[1].started_at_ms, facts[0].started_at_ms);
    assert_eq!(facts[1].ended_at_ms, Some(now));
    assert_eq!(facts[1].status, Some(outcome));
}

fn state(store: &AlfonsoCoreStore, id: &str, state: &str, now: i64, settled: bool) {
    let task = store.get_task(id).unwrap().unwrap();
    let update = TaskStateUpdate {
        task_state: Some(state.into()),
        status_snapshot: Some(state.into()),
        completed_at: status(state, None).map(|_| now),
        ..Default::default()
    };
    let result = if settled {
        store.terminalize_with_intents(id, &update, task.row_version, &[], false, false, now)
    } else {
        store.update_task_state(id, &update, task.row_version, now)
    }
    .unwrap();
    assert!(matches!(result, TaskCasOutcome::Applied { .. }));
}

fn launch(store: &AlfonsoCoreStore, id: &str) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                substrate: Some("broca".into()),
                parent_session_id: Some("fixture-head".into()),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    assert!(job_facts(store, JobKind::Worker, id).is_empty());
    state(store, id, "starting", 20, false);
    let facts = job_facts(store, JobKind::Worker, id);
    assert_eq!(
        facts.len(),
        1,
        "the worker must be visible before session bind"
    );
    assert_eq!(facts[0].started_at_ms, Some(20));
    let task = store.get_task(id).unwrap().unwrap();
    assert!(task.session_id.is_none());
    store
        .set_task_session(id, id, task.row_version, 25)
        .unwrap();
    state(store, id, "running", 30, false);
}

#[test]
fn worker_terminal_writers_emit_one_end_and_detach_is_not_an_end() {
    let store = store();
    for (id, terminal, outcome, settled) in [
        ("bg_transition", "error", JobStatus::Failed, false),
        ("bg_settlement", "completed", JobStatus::Succeeded, true),
        ("bg_recovery", "interrupt", JobStatus::Failed, true),
        ("bg_replacement", "cancelled", JobStatus::Stopped, true),
    ] {
        launch(&store, id);
        if id == "bg_recovery" {
            state(&store, id, "detached_running", 35, false);
            assert_eq!(job_facts(&store, JobKind::Worker, id).len(), 1);
            state(&store, id, "running", 36, false);
            assert_eq!(job_facts(&store, JobKind::Worker, id).len(), 1);
        }
        state(&store, id, terminal, 40, settled);
        state(&store, id, terminal, 41, settled);
        assert_end(&store, JobKind::Worker, id, outcome, 40);
    }
}

#[test]
fn worker_pause_stop_and_confirmed_resume_supersede_the_same_job() {
    let store = store();
    let id = "bg_paused";
    launch(&store, id);
    assert!(store
        .record_task_pause(id, "fixture-head", "fixture pause", Some("run-1"), 40)
        .unwrap());
    assert_eq!(job_facts(&store, JobKind::Worker, id).len(), 1);
    assert!(store.record_paused_slot_release(id, false, 50).unwrap());
    assert!(store.record_paused_slot_release(id, false, 51).unwrap());
    assert_end(&store, JobKind::Worker, id, JobStatus::Stopped, 50);
    store.complete_task_resume(id, 60).unwrap();
    state(&store, id, "completed", 70, true);
    let facts = job_facts(&store, JobKind::Worker, id);
    assert_eq!(facts.len(), 4);
    assert_eq!(facts[2].supersedes.as_ref(), Some(&facts[1].fact_id));
    assert_eq!(facts[2].started_at_ms, Some(20));
    assert_eq!(facts[2].ended_at_ms, None);
    assert_eq!(facts[2].status, None);
    assert_eq!(facts[3].supersedes.as_ref(), Some(&facts[2].fact_id));
    assert_eq!(facts[3].ended_at_ms, Some(70));
    assert_eq!(facts[3].status, Some(JobStatus::Succeeded));
}

#[test]
fn sidekick_finish_cancel_and_boot_loss_emit_one_end() {
    let store = store();
    for id in ["sk_finish", "sk_cancel", "sk_boot", "sk_retained"] {
        store
            .record_agent_sidekick_work(id, "fixture-agent", "Fixture sidekick", 10)
            .unwrap();
    }
    store
        .finish_agent_sidekick_work("sk_finish", "answered", 20)
        .unwrap();
    assert!(store.cancel_retired_sidekick_item("sk_cancel", 20).unwrap());
    store
        .lose_agent_sidekick_work_on_boot(20, &["sk_retained".into()])
        .unwrap();
    store
        .lose_agent_sidekick_work_on_boot(30, &["sk_retained".into()])
        .unwrap();
    assert_end(
        &store,
        JobKind::Sidekick,
        "sk_finish",
        JobStatus::Succeeded,
        20,
    );
    assert_end(
        &store,
        JobKind::Sidekick,
        "sk_cancel",
        JobStatus::Stopped,
        20,
    );
    assert_end(&store, JobKind::Sidekick, "sk_boot", JobStatus::Failed, 20);
    assert_eq!(job_facts(&store, JobKind::Sidekick, "sk_retained").len(), 1);
}

#[test]
fn attribution_replay_recovers_all_job_facts_skipped_by_legacy_cursor() {
    let store = store();
    launch(&store, "bg_replay");
    state(&store, "bg_replay", "completed", 40, true);
    let mut after = 0;
    let mut saw_hidden = 0;
    loop {
        let page = store.attribution_read(after, 1).unwrap();
        let next = page.next.parse().unwrap();
        if next == after {
            assert_eq!(after, page.through);
            break;
        }
        assert_eq!(next, after + 1);
        if page.facts.is_empty() {
            saw_hidden += 1;
        }
        after = next;
    }
    assert_eq!(saw_hidden, 2);
    assert_end(
        &store,
        JobKind::Worker,
        "bg_replay",
        JobStatus::Succeeded,
        40,
    );
}

#[test]
fn attribution_job_triggers_measure_busy_worker_updates() {
    use rusqlite::StatementStatus::VmStep;
    let store = store();
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000)
            INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
            SELECT printf('bg_busy_%d',i),'running','running',1,1 FROM n;")?;
        let write = || -> rusqlite::Result<(i32, std::time::Duration)> {
            let mut statement = tx.prepare("UPDATE manager_task SET task_state=task_state, time_updated=time_updated+1")?;
            let start = std::time::Instant::now();
            assert_eq!(statement.execute([])?, 2000);
            Ok((statement.get_status(VmStep), start.elapsed()))
        };
        let (enabled, with_time) = write()?;
        tx.execute_batch("DROP TRIGGER temp.attribution_worker_job_edge")?;
        let (baseline, without_time) = write()?;
        eprintln!("busy worker write (2000 rows): {enabled} VM steps with trigger ({with_time:?}); {baseline} without ({without_time:?}); +{} VM steps per row", (enabled - baseline) as f64 / 2000.0);
        assert!(enabled > baseline);
        assert_eq!(tx.query_row("SELECT count(*) FROM attribution_fact", [], |row| row.get::<_, i64>(0))?, 0);
        tx.rollback()
    }).unwrap();
}
