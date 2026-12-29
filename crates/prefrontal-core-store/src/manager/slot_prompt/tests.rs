use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use rusqlite::StatementStatus::VmStep;
use serde_json::{json, Value};
use std::{cell::RefCell, sync::mpsc, thread, time::Duration};

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

const RUN: &str = r#"{"latest_run_id":"run-a","last_active_status_at":100,
    "mason_report_retries":{"run-a":{"started_at":80,"last_attempt_at":99,"failures":4}}}"#;
const PROMPT: &str = r#"{"effect_id":"effect-a"}"#;
const TIMEOUT: Duration = Duration::from_secs(10);

type Pause = (mpsc::Sender<()>, mpsc::Receiver<()>);
thread_local! {
    static BEFORE_HYDRATION: RefCell<Option<Pause>> = const { RefCell::new(None) };
}

// Let a writer commit after candidate selection has fixed the reader snapshot.
pub(super) fn pause_before_hydration() {
    if let Some((entered, resume)) = BEFORE_HYDRATION.with(|pause| pause.take()) {
        entered.send(()).unwrap();
        resume.recv().expect("resume slot prompt reader");
    }
}

fn seed_pending(store: &AlfonsoCoreStore, progress: &str) {
    store
        .with_conn(|conn| {
            conn.execute(
        "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,
            substrate,agent,time_created,time_updated,progress_json)
         VALUES('z-pending','running','running','live','broca','mason',1,2,?1)",
        [progress],
    )
        })
        .unwrap();
}

fn progress(task: &ManagerTaskRecord) -> Value {
    serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap()
}

fn run(task: &ManagerTaskRecord) -> Value {
    serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap()
}

fn candidate_plan_and_steps(store: &AlfonsoCoreStore) -> (String, i32) {
    store
        .with_read(|conn| {
            let indexed = format!("SELECT *{CANDIDATES}");
            let sql = SLOT_PROMPTS.sql(conn, &indexed)?;
            let plan =
                conn.query_row(&format!("EXPLAIN QUERY PLAN {sql}"), [], |row| row.get(3))?;
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map([], row_to_task_projection)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), 2);
            Ok((plan, stmt.get_status(VmStep)))
        })
        .unwrap()
}

#[test]
fn slot_prompt_lookup_preserves_candidates_and_hydration_with_sparse_plan() {
    let scratch = ScratchDir::new("slot-prompt-plan");
    let descriptor = dev_descriptor(
        "slot-prompt-plan",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    seed_pending(&store, r#"{"slot_prompt":{"effect_id":"effect-a"}}"#);
    store
        .with_conn(|conn| {
            conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,
            time_created,time_updated,progress_json) VALUES
            ('a-completed','completed','completed','terminal',1,2,'{\"slot_prompt\":{}}'),
            ('malformed','completed','completed','terminal',1,2,'{invalid'),
            ('non-object','completed','completed','terminal',1,2,'{\"slot_prompt\":[]}'),
            ('absent','completed','completed','terminal',1,2,NULL);
         WITH RECURSIVE series(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM series WHERE n<1024)
         INSERT INTO manager_task(background_task_id,status_snapshot,task_state,recovery_state,
            time_created,time_updated,progress_json)
            SELECT 'history-' || n,'completed','completed','terminal',1,2,
                json_object('output',printf('%4096c','x')) FROM series;",
    )
        })
        .unwrap();
    store
        .set_task_run_observation("z-pending", Some(RUN), Some(("run-a", 101)), 102)
        .unwrap();

    let (plan, scan_steps) = candidate_plan_and_steps(&store);
    assert_eq!(
        plan, "SCAN manager_task",
        "no index build during store open"
    );
    let scan = store.list_slot_prompt_tasks().unwrap();
    assert_eq!(
        scan.iter()
            .map(|task| task.background_task_id.as_str())
            .collect::<Vec<_>>(),
        ["z-pending", "a-completed"]
    );
    assert_eq!(
        progress(&scan[0])["brocaLastActiveRun"],
        json!({"runId":"run-a","at":101})
    );
    assert_eq!(run(&scan[0])["last_active_status_at"], 100);
    assert_eq!(
        run(&scan[0])["mason_report_retries"]["run-a"]["failures"],
        4
    );
    assert_eq!(scan[0].time_updated, 102);

    store.prepare_deferred_migration_indexes().unwrap();
    let (plan, indexed_steps) = candidate_plan_and_steps(&store);
    assert_eq!(
        plan,
        "SCAN manager_task USING INDEX manager_task_slot_prompt_idx"
    );
    assert!(
        indexed_steps * 10 < scan_steps,
        "indexed: {indexed_steps}, fallback: {scan_steps}"
    );
    assert_eq!(store.list_slot_prompt_tasks().unwrap(), scan);
}

#[test]
fn slot_prompt_lookup_keeps_its_snapshot_while_writer_commits() {
    let scratch = ScratchDir::new("slot-prompt-snapshot");
    let descriptor = dev_descriptor(
        "slot-prompt-snapshot",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    seed_pending(&store, r#"{"slot_prompt":{}}"#);
    store
        .set_task_run_observation("z-pending", Some(RUN), Some(("run-a", 101)), 102)
        .unwrap();
    let before = store.list_slot_prompt_tasks().unwrap();
    let newer_run = RUN.replace("\"failures\":4", "\"failures\":5");

    thread::scope(|scope| {
        let store = &store;
        let (entered, paused) = mpsc::channel();
        let (resume, released) = mpsc::channel();
        let reader = scope.spawn(move || {
            BEFORE_HYDRATION.with(|pause| pause.replace(Some((entered, released))));
            store.list_slot_prompt_tasks().unwrap()
        });
        paused
            .recv_timeout(TIMEOUT)
            .expect("candidate scan reached hydration");

        let (committed, written) = mpsc::channel();
        let writer = scope.spawn(move || {
            let result = store.set_task_run_observation(
                "z-pending",
                Some(&newer_run),
                Some(("run-a", 201)),
                202,
            );
            let _ = committed.send(result);
        });
        let result = written.recv_timeout(TIMEOUT);
        resume.send(()).unwrap();
        result
            .expect("writer must commit before lookup resumes")
            .unwrap();
        assert_eq!(reader.join().unwrap(), before);
        writer.join().unwrap();
    });

    let after = store.list_slot_prompt_tasks().unwrap();
    assert_eq!(progress(&after[0])["brocaLastActiveRun"]["at"], 201);
    assert_eq!(
        run(&after[0])["mason_report_retries"]["run-a"]["failures"],
        5
    );
}

#[test]
fn slot_prompt_index_tracks_set_replaced_progress_clear_and_restart() {
    let scratch = ScratchDir::new("slot-prompt-restart");
    let descriptor = dev_descriptor(
        "slot-prompt-restart",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    seed_pending(&store, r#"{"startupSteers":["steer-a"],"old":true}"#);
    assert!(store.list_slot_prompt_tasks().unwrap().is_empty());

    let initial = store.get_task("z-pending").unwrap().unwrap();
    let TaskCasOutcome::Applied { row_version } = store
        .update_slot_prompt("z-pending", Some(PROMPT), initial.row_version, 3)
        .unwrap()
    else {
        panic!("setting the slot prompt lost its CAS");
    };
    let tasks = store.list_slot_prompt_tasks().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(progress(&tasks[0])["slot_prompt"]["effect_id"], "effect-a");
    let update = TaskStateUpdate {
        progress_json: Some(r#"{"new":true}"#.into()),
        ..Default::default()
    };
    assert!(matches!(
        store
            .update_task_state("z-pending", &update, row_version, 4)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let replaced = store.list_slot_prompt_tasks().unwrap();
    assert_eq!(replaced.len(), 1);
    assert_eq!(
        progress(&replaced[0]),
        json!({
            "new": true, "slot_prompt": {"effect_id": "effect-a"}, "startupSteers": ["steer-a"],
        })
    );
    drop(store);

    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(store.list_slot_prompt_tasks().unwrap(), replaced);
    assert!(!store
        .clear_slot_prompt("z-pending", Some("other-effect"), 5)
        .unwrap());
    assert_eq!(store.list_slot_prompt_tasks().unwrap(), replaced);
    assert!(store
        .clear_slot_prompt("z-pending", Some("effect-a"), 6)
        .unwrap());
    assert!(store.list_slot_prompt_tasks().unwrap().is_empty());
    drop(store);

    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert!(store.list_slot_prompt_tasks().unwrap().is_empty());
    let task = store.get_task("z-pending").unwrap().unwrap();
    assert_eq!(progress(&task), json!({"new": true}));
}
