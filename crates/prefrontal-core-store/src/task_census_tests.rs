use super::*;
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

fn store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("task-census");
    let descriptor = crate::dev_descriptor(
        "task-census",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch);
    for (at, id) in [(1, "first"), (2, "second"), (3, "third")] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                at,
            )
            .unwrap();
    }
    store
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE manager_task SET substrate_run_json='{\"latest_run_id\":\"run\",\"kept\":\"x\"}';
                 INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json,last_active_status_at,active_run_id,active_at)
                 VALUES('second',10,'{\"latest_run_id\":\"run\"}',5,'run',6);",
            )
        })
        .unwrap();
    store
}

fn listed(store: &AlfonsoCoreStore) -> Vec<Arc<ManagerTaskRecord>> {
    let tasks = store.list_non_terminal_tasks().unwrap();
    tasks.into_iter().map(Arc::new).collect()
}

/// After each write, a census refreshed from the previous one equals a fresh
/// `list_non_terminal_tasks`, and reads in full only the rows the write moved.
#[test]
fn a_refreshed_census_equals_a_fresh_list_and_rereads_only_moved_rows() {
    let store = store();
    let (mut census, reads) = store.non_terminal_census(None).unwrap();
    assert_eq!(census.tasks(), listed(&store));
    assert_eq!(
        reads,
        CensusReads {
            full: 3,
            clocks: 0,
            reused: 0
        }
    );
    for (sql, expected) in [
        ("SELECT 1", CensusReads { full: 0, clocks: 0, reused: 3 }),
        (
            "UPDATE manager_task_run_heartbeat SET last_active_status_at=20,time_updated=20 WHERE background_task_id='second'",
            CensusReads { full: 0, clocks: 1, reused: 2 },
        ),
        (
            "UPDATE manager_task_run_heartbeat SET last_active_status_at=NULL,last_control_event_at=21,time_updated=21 WHERE background_task_id='second'",
            CensusReads { full: 0, clocks: 1, reused: 2 },
        ),
        (
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=NULL,time_updated=22 WHERE background_task_id='second'",
            CensusReads { full: 0, clocks: 1, reused: 2 },
        ),
        (
            "UPDATE manager_task SET progress_json='{\"wait\":true}' WHERE background_task_id='first'",
            CensusReads { full: 1, clocks: 0, reused: 2 },
        ),
        (
            "UPDATE manager_task_run_heartbeat SET run_observation_json='{\"latest_run_id\":\"next\"}' WHERE background_task_id='second'",
            CensusReads { full: 1, clocks: 0, reused: 2 },
        ),
        (
            "INSERT INTO manager_task_mason_report_retry(background_task_id,run_id,started_at,last_attempt_at,failures,time_updated) VALUES('third','run',1,12,1,12)",
            CensusReads { full: 1, clocks: 0, reused: 2 },
        ),
        // An earlier step ends a task: the refreshed census no longer has it.
        (
            "UPDATE manager_task SET task_state='completed' WHERE background_task_id='first'",
            CensusReads { full: 0, clocks: 0, reused: 2 },
        ),
    ] {
        store.with_conn(|c| c.execute_batch(sql)).unwrap();
        let (next, reads) = store.non_terminal_census(Some(census)).unwrap();
        assert_eq!(
            next.tasks(),
            listed(&store),
            "a refreshed census must equal a fresh list: {sql}"
        );
        assert_eq!(reads, expected, "{sql}");
        census = next;
    }
    assert!(!census
        .tasks()
        .iter()
        .any(|task| task.background_task_id == "first"));
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "fourth".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            4,
        )
        .unwrap();
    let (next, reads) = store.non_terminal_census(Some(census)).unwrap();
    assert_eq!(next.tasks(), listed(&store));
    assert_eq!(
        reads,
        CensusReads {
            full: 1,
            clocks: 0,
            reused: 2
        },
        "a new task is read"
    );
}

#[test]
fn active_at_only_census_refresh_moves_the_cached_run() {
    let store = store();
    let (census, _) = store.non_terminal_census(None).unwrap();
    let run_address = |census: &NonTerminalCensus| {
        census.rows[1]
            .1
            .substrate_run_json
            .as_ref()
            .unwrap()
            .as_ptr()
    };
    let old_address = run_address(&census);
    store.with_conn(|c| c.execute(
        "UPDATE manager_task_run_heartbeat SET active_at=20,time_updated=20 WHERE background_task_id='second'", [],
    )).unwrap();
    let (next, reads) = store.non_terminal_census(Some(census)).unwrap();
    assert_eq!(
        reads,
        CensusReads {
            full: 0,
            clocks: 1,
            reused: 2
        }
    );
    assert_eq!(next.tasks(), listed(&store));
    assert_eq!(run_address(&next), old_address, "keep the owned run buffer");
}
