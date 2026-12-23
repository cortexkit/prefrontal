use super::WorkerCatalogRecords;
use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};
use serde_json::{json, Value};

const TASK: &str = "worker";

fn open(progress: Option<Value>) -> AlfonsoCoreStore {
    let dir = ScratchDir::new("worker-catalog-records");
    let store = open_migrated_for_tests(&dev_descriptor(
        "worker-catalog-records",
        dir.join("core.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,
                    recovery_state,progress_json,row_version,time_created,time_updated)
                 VALUES('worker','session','broca','running','running','live',?1,4,1,1)",
                [progress.map(|value| value.to_string())],
            )
        })
        .unwrap();
    store
}

fn stored(store: &AlfonsoCoreStore) -> (Option<String>, i64) {
    store
        .with_conn(|c| {
            c.query_row(
                "SELECT progress_json,row_version FROM manager_task WHERE background_task_id='worker'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap()
}

fn records(slot: Option<Value>, turn: Option<Value>) -> WorkerCatalogRecords {
    WorkerCatalogRecords {
        slot_prompt: slot,
        stopped_turn: turn,
    }
}

/// A prompt that started its turn: it leaves the queue and its hold moves to the turn.
fn delivered() -> WorkerCatalogRecords {
    records(None, Some(json!({"held":"episode","detail":null})))
}

#[test]
fn both_records_change_together_and_other_progress_stays() {
    let slot = json!({"text":"a","detail":null});
    let store = open(Some(json!({"turns":3,"slot_prompt":slot})));
    let read = records(Some(slot), None);
    assert!(store
        .update_worker_catalog_records(TASK, &read, &delivered(), 9)
        .unwrap());
    let (progress, version) = stored(&store);
    assert_eq!(version, 5, "one write");
    assert_eq!(
        serde_json::from_str::<Value>(&progress.unwrap()).unwrap(),
        json!({"turns":3,"workerCatalogTurn":{"held":"episode","detail":null}})
    );

    // A task without any progress yet.
    let store = open(None);
    let both = records(Some(json!({"text":"b"})), Some(json!({"held":1})));
    assert!(store
        .update_worker_catalog_records(TASK, &WorkerCatalogRecords::default(), &both, 9)
        .unwrap());
    assert_eq!(
        WorkerCatalogRecords::from_progress(stored(&store).0.as_deref()),
        both
    );
    assert!(!store
        .update_worker_catalog_records("gone", &both, &delivered(), 9)
        .unwrap());
}

#[test]
fn a_changed_slot_prompt_is_not_overwritten() {
    let store = open(Some(json!({"slot_prompt":{"text":"newer"}})));
    let before = stored(&store);
    for read in [
        records(Some(json!({"text":"older"})), None),
        records(None, None),
    ] {
        assert!(!store
            .update_worker_catalog_records(TASK, &read, &delivered(), 9)
            .unwrap());
    }
    assert_eq!(stored(&store), before);
}

#[test]
fn a_changed_stopped_turn_is_not_overwritten() {
    let slot = Some(json!({"text":"same"}));
    let store = open(Some(
        json!({"slot_prompt":slot,"workerCatalogTurn":{"held":"newer"}}),
    ));
    let before = stored(&store);
    for turn in [Some(json!({"held":"older"})), None] {
        assert!(!store
            .update_worker_catalog_records(TASK, &records(slot.clone(), turn), &delivered(), 9)
            .unwrap());
    }
    assert_eq!(stored(&store), before);
}

#[test]
fn an_interrupted_write_leaves_neither_record_changed() {
    let slot = json!({"text":"a"});
    let store = open(Some(json!({"slot_prompt":slot})));
    let before = stored(&store);
    // Fail after the row is written, whether the slot prompt or the stopped turn changed.
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER interrupt AFTER UPDATE OF progress_json ON manager_task
                 WHEN json_extract(NEW.progress_json,'$.slot_prompt') IS NULL
                    OR json_extract(NEW.progress_json,'$.workerCatalogTurn') IS NOT NULL
                 BEGIN SELECT RAISE(ABORT,'interrupted'); END",
            )
        })
        .unwrap();
    let read = records(Some(slot), None);
    assert!(store
        .update_worker_catalog_records(TASK, &read, &delivered(), 9)
        .is_err());
    assert_eq!(stored(&store), before);
    store
        .with_conn(|c| c.execute_batch("DROP TRIGGER interrupt"))
        .unwrap();
    assert!(store
        .update_worker_catalog_records(TASK, &read, &delivered(), 9)
        .unwrap());
}
