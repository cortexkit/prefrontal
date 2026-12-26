use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::Connection;

#[test]
fn finished_task_payload_moves_and_normal_reads_preserve_bytes_while_unfinished_stays_live() {
    let scratch = ScratchDir::new("archive-enabled-integration");
    let path = scratch.path().join("store.db");
    let descriptor = dev_descriptor("archive-enabled-integration", path.to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let run = " {\"active_run_id\":null,\"latest_run_id\":\"run\",\"report\":{\"body\":\"retained run bytes\"}} ";
    let routing = " {\"project_id\":\"project\",\"bulk\":\"retained routing bytes\"} ";
    let prompt = " {\"parts\":[\"retained prompt bytes\"]} ";
    for id in ["finished", "not-finalized", "running"] {
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    parent_session_id: Some("parent".into()),
                    task_state: Some(
                        if id == "running" {
                            "running"
                        } else {
                            "completed"
                        }
                        .into(),
                    ),
                    status_snapshot: if id == "running" {
                        "running"
                    } else {
                        "completed"
                    }
                    .into(),
                    routing_json: Some(routing.into()),
                    initial_prompt_json: Some(prompt.into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.set_task_substrate_run_json(id, Some(run), 2).unwrap();
    }
    assert!(store.mark_finalized("finished", 3).unwrap());
    let before = store.list_tasks_by_parent("parent").unwrap();
    assert!(!store.archive_payload_indexes_ready().unwrap());
    store.prepare_archive_payload_indexes().unwrap();
    let report = store.archive_payload_batch().unwrap();
    assert_eq!(
        (report.selected, report.moved, report.quarantined),
        (1, 1, 0)
    );

    let live = Connection::open(&path).unwrap();
    for id in ["finished", "not-finalized", "running"] {
        let (reference, live_routing, live_prompt): (Option<String>, Option<String>, Option<String>) = live
            .query_row(
                "SELECT substrate_run_archive_sha256,routing_json,initial_prompt_json FROM manager_task WHERE background_task_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        if id == "finished" {
            assert!(reference.is_some());
            assert_eq!((live_routing, live_prompt), (None, None));
        } else {
            assert!(reference.is_none());
            assert_eq!(live_routing.as_deref(), Some(routing));
            assert_eq!(live_prompt.as_deref(), Some(prompt));
        }
        let expected = before
            .iter()
            .find(|task| task.background_task_id == id)
            .unwrap();
        let actual = store.get_task(id).unwrap().unwrap();
        assert_eq!(&actual, expected);
    }
    assert_eq!(store.archive_payload_batch().unwrap().selected, 0);
    assert_eq!(store.archive_payload_batch().unwrap().selected, 0);
    drop(live);
    drop(store);
    let reopened = open_migrated_for_tests(&descriptor).unwrap();
    assert!(reopened.archive_payload_indexes_ready().unwrap());
    assert_eq!(reopened.list_tasks_by_parent("parent").unwrap(), before);
    assert_eq!(reopened.archive_payload_batch().unwrap().selected, 0);
}
