use crate::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir};
use prefrontal_core::manager::ManagerTaskStore;
use rusqlite::{params, Connection};

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("worker-pause-retirement");
    let store = open_migrated_for_tests(&dev_descriptor(
        "worker-pause-retirement",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn task(c: &Connection, id: &str, state: &str, at: i64) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,
              time_created,time_updated,progress_json)
         VALUES(?1,'head',?2,?2,?3,?3,'{\"ownerPauseStoppedAt\":1,\"ownerResumeQueuedAt\":2}')",
        params![id, state, at],
    )?;
    Ok(())
}

fn link(c: &Connection, item: &str, id: &str, at: i64) -> rusqlite::Result<()> {
    c.execute(
        "INSERT OR IGNORE INTO work_items(id,type,title,status,created_by,created_at,updated_at)
         VALUES(?1,'task','work','open','head',1,1)",
        [item],
    )?;
    c.execute(
        "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
         VALUES('wex_'||?2,?1,?2,?3)",
        params![item, id, at],
    )?;
    Ok(())
}

fn pause(store: &AlfonsoCoreStore, id: &str) {
    assert!(store
        .record_task_pause(id, "head", "hold", None, 2)
        .unwrap());
}

fn assert_ended(store: &AlfonsoCoreStore, id: &str, at: i64, kind: &str) {
    let task = store.get_task(id).unwrap().unwrap();
    assert_eq!(task.finalized_at, None, "{id}");
    assert_eq!(task.progress_json.as_deref(), Some("{}"), "{id}");
    assert_eq!(
        store.get_task_pause(id).unwrap().unwrap().resumed_at,
        Some(at),
        "{id}"
    );
    assert!(!store.is_task_paused(id).unwrap(), "{id}");
    assert!(
        !store
            .paused_tasks_for_parent("head")
            .unwrap()
            .iter()
            .any(|pause| pause.background_task_id == id),
        "{id}"
    );
    let events = store.task_pause_events(id).unwrap();
    assert_eq!(events.len(), 2, "{id}: {events:?}");
    assert_eq!(events[1]["kind"], kind, "{id}");
    assert_eq!(events[1]["at"], at, "{id}");
    assert_eq!(store.task_paused_total_ms(id, 100).unwrap(), at - 2, "{id}");
    assert!(
        !store
            .record_task_pause(id, "head", "late", None, 30)
            .unwrap(),
        "{id}"
    );
}

#[test]
fn owner_pause_ends_on_persisted_terminal_manager_states_without_finalization() {
    let (_dir, store) = fixture();
    for (state, write) in [
        ("cancelled", "task_state"),
        ("error", "task_state"),
        ("timeout", "status_snapshot"),
        ("interrupt", "task_state"),
    ] {
        store.with_conn(|c| task(c, state, "running", 1)).unwrap();
        pause(&store, state);
        store.with_conn(|c| {
            if write == "status_snapshot" {
                c.execute("UPDATE manager_task SET task_state=NULL,status_snapshot=?1,time_updated=3 WHERE background_task_id=?1", [state])?;
            } else {
                c.execute("UPDATE manager_task SET task_state=?1,time_updated=3 WHERE background_task_id=?1", [state])?;
            }
            Ok(())
        }).unwrap();
        assert_ended(&store, state, 3, state);
    }
}

#[test]
fn owner_pause_ends_when_its_item_settles_or_is_cancelled() {
    let (_dir, store) = fixture();
    for (status, kind) in [
        ("done", "settled"),
        ("cancelled", "superseded_by_cancellation"),
    ] {
        store
            .with_conn(|c| {
                task(c, status, "completed", 1)?;
                link(c, status, status, 1)
            })
            .unwrap();
        pause(&store, status);
        store.with_conn(|c| {
            c.execute("UPDATE work_items SET status=?1,delivery_execution_id=?1,completed_at=3,updated_at=3 WHERE id=?1", [status])?;
            Ok(())
        }).unwrap();
        assert_ended(&store, status, 3, kind);
    }
}

#[test]
fn owner_pause_ends_when_a_newer_execution_is_linked_even_before_settlement() {
    let (_dir, store) = fixture();
    store
        .with_conn(|c| {
            task(c, "prior", "completed", 1)?;
            link(c, "item", "prior", 1)?;
            task(c, "replacement", "running", 1)?;
            task(c, "late_link", "running", 1)
        })
        .unwrap();
    pause(&store, "prior");
    pause(&store, "replacement");
    pause(&store, "late_link");
    store
        .with_conn(|c| {
            link(c, "item", "replacement", 3)?;
            link(c, "item", "late_link", 1)
        })
        .unwrap();
    assert_ended(&store, "prior", 3, "superseded_by_relaunch");
    assert_ended(&store, "late_link", 3, "superseded_by_relaunch");
    assert!(store.is_task_paused("replacement").unwrap());
}
