use super::*;
use prefrontal_core::manager::TaskStateUpdate;

fn attempt(store: &AlfonsoCoreStore, item: &str, task: &str, state: &str, at: i64) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.into(),
                task_state: Some(state.into()),
                status_snapshot: state.into(),
                substrate: Some("broca".into()),
                ..Default::default()
            },
            at,
        )
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET session_id=?1 WHERE background_task_id=?1",
                [task],
            )?;
            c.execute(
                "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
                 VALUES(?1,?2,?1,?3)",
                params![task, item, at],
            )
        })
        .unwrap();
}

fn finalized(store: &AlfonsoCoreStore, task: &str) -> Option<i64> {
    store.get_task(task).unwrap().unwrap().finalized_at
}

fn end_queued(store: &AlfonsoCoreStore, task: &str) -> bool {
    store
        .with_read(|c| {
            c.prepare(
                "SELECT 1 FROM entorhinal_session_sync WHERE background_task_id=?1 AND op='end'",
            )?
            .exists([task])
        })
        .unwrap()
}

#[test]
fn settlement_finishes_all_three_ended_attempts() {
    let (_dir, store, input) = settle_fixture("bg_delivered");
    attempt(&store, &input.item_id, "bg_first", "error", 10);
    attempt(&store, &input.item_id, "bg_second", "cancelled", 20);
    store.with_conn(|c| c.execute(
        "UPDATE work_item_executions SET created_at=100 WHERE background_task_id='bg_delivered'", [],
    )).unwrap();
    let mut input = input;
    input.expected_state_version = store
        .settlement_context(&input.item_id)
        .unwrap()
        .state_version;

    assert_eq!(store.settle_work_item(&input).unwrap().outcome, "settled");
    let closed = finalized(&store, "bg_delivered").unwrap();
    for task in ["bg_first", "bg_second"] {
        assert_eq!(finalized(&store, task), Some(closed));
        assert!(end_queued(&store, task), "session end is queued for {task}");
    }
    store.settle_work_item(&input).unwrap();
    assert_eq!(finalized(&store, "bg_first"), Some(closed));
}

#[test]
fn shared_attempt_waits_for_the_other_item() {
    let (_dir, store, input) = settle_fixture("bg_shared");
    let other = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Other item"))
        .unwrap();
    store.with_conn(|c| c.execute(
        "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,adoption_state)
         VALUES('other-attempt',?1,'bg_shared',1,'superseded_by_adoption')", [&other.id],
    )).unwrap();

    assert_eq!(store.settle_work_item(&input).unwrap().outcome, "settled");
    assert_eq!(finalized(&store, "bg_shared"), None);
    assert!(!end_queued(&store, "bg_shared"));
    store
        .set_status(&other.id, WorkItemStatus::Cancelled)
        .unwrap();
    assert!(finalized(&store, "bg_shared").is_some());
}

#[test]
fn live_attempt_finishes_only_when_its_run_ends() {
    let (_dir, store, input) = settle_fixture("bg_last");
    attempt(&store, &input.item_id, "bg_live", "running", 10);
    store
        .set_status(&input.item_id, WorkItemStatus::Cancelled)
        .unwrap();
    assert_eq!(finalized(&store, "bg_live"), None);
    assert!(!end_queued(&store, "bg_live"));

    let version = store.get_task("bg_live").unwrap().unwrap().row_version;
    store
        .update_task_state(
            "bg_live",
            &TaskStateUpdate {
                task_state: Some("error".into()),
                status_snapshot: Some("error".into()),
                completed_at: Some(50),
                ..Default::default()
            },
            version,
            50,
        )
        .unwrap();
    assert_eq!(finalized(&store, "bg_live"), Some(50));
    assert!(end_queued(&store, "bg_live"));
}
