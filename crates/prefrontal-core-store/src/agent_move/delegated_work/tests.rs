use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("agent-move-delegated-work");
    let store = open_migrated_for_tests(&dev_descriptor(
        "agent-move-delegated-work",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES
                    ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'pi','owner','owner-session',1,1),
                    ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','head',1,'pi','other','other-session',1,1);",
            )
        })
        .unwrap();
    (dir, store)
}

#[test]
fn newest_fifty_are_returned_with_exact_total_across_sources() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            for i in 1..=53 {
                c.execute(
                    "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
                     VALUES(?1,'owner',?2,'running',?3)",
                    params![format!("sk_{i}"), format!("Research {i}"), i],
                )?;
            }
            c.execute_batch(
                "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
                 VALUES('indexer','refresh','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Refresh index','open','fixture',54);
                 INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
                 VALUES('sk_other','other','Other research','running',55);",
            )
        })
        .unwrap();

    let work = store.agent_move_delegated_work("owner").unwrap();
    assert_eq!(work.total, 54);
    assert_eq!(work.items.len(), 50);
    assert_eq!(
        work.items[0],
        DelegatedWorkItem {
            kind: DelegatedWorkKind::ModuleWork,
            id: "refresh".into(),
            title: "Refresh index".into(),
            state: "open".into(),
        }
    );
    assert_eq!(
        work.items[1..]
            .iter()
            .map(|item| item.id.clone())
            .collect::<Vec<_>>(),
        (5..=53)
            .rev()
            .map(|i| format!("sk_{i}"))
            .collect::<Vec<_>>()
    );
    let other = store.agent_move_delegated_work("other").unwrap();
    assert_eq!(other.total, 1);
    assert_eq!(other.items[0].id, "sk_other");
}

#[test]
fn detached_sidekick_and_awaited_work_follow_their_durable_owners() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated)
                 VALUES('paused','owner-session','running','running',10,10);
                 INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason)
                 VALUES('paused','owner',11,'waiting for input');
                 INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms) VALUES
                    ('prefrontal','sk_detached','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Sidekick research','open','prefrontal',12),
                    ('indexer','refresh','worker','paused','Refresh index','open','fixture',13),
                    ('prefrontal','sk_unrecorded','worker','paused','More research','open','prefrontal',14);
                 INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
                 VALUES('sk_detached','owner','Read design','running',12);",
            )
        })
        .unwrap();

    let work = store.agent_move_delegated_work("owner").unwrap();
    assert_eq!(work.total, 4);
    assert_eq!(
        work.items
            .iter()
            .map(|item| (
                item.kind,
                item.id.as_str(),
                item.title.as_str(),
                item.state.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            (
                DelegatedWorkKind::Sidekick,
                "sk_unrecorded",
                "More research",
                "running"
            ),
            (
                DelegatedWorkKind::ModuleWork,
                "refresh",
                "Refresh index",
                "open"
            ),
            (
                DelegatedWorkKind::Sidekick,
                "sk_detached",
                "Read design",
                "running"
            ),
            (DelegatedWorkKind::Worker, "paused", "paused", "paused"),
        ]
    );
    assert_eq!(store.agent_move_delegated_work("other").unwrap().total, 0);

    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "UPDATE awaited_work SET state='cancelled',ended_at_ms=15 WHERE work_key='sk_detached';
                 UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled',time_updated=15
                 WHERE background_task_id='paused';",
            )
        })
        .unwrap();
    assert_eq!(
        store.agent_move_delegated_work("owner").unwrap(),
        DelegatedWork::default()
    );
}

#[test]
fn discarded_and_rejected_deliveries_do_not_block_even_if_the_item_is_open() {
    let (_dir, store) = fixture();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES
                    ('discarded','task','Discarded patch','open','owner-session',10,10),
                    ('rejected','task','Rejected patch','open','owner-session',10,10),
                    ('reviewable','task','Reviewable patch','open','owner-session',10,10);
                 INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated,completed_at,finalized_at) VALUES
                    ('run-discarded','owner-session','completed','completed',10,12,11,12),
                    ('run-rejected','owner-session','completed','completed',10,12,11,12),
                    ('run-reviewable','owner-session','completed','completed',10,11,11,NULL);
                 INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES
                    ('x-discarded','discarded','run-discarded',10),
                    ('x-rejected','rejected','run-rejected',10),
                    ('x-reviewable','reviewable','run-reviewable',10);
                 INSERT INTO manager_task_result(background_task_id,declaration_ordinal,snapshotted_at,source_session_id,result_text) VALUES
                    ('run-discarded',1,11,'discarded-worker','Delivered'),
                    ('run-rejected',1,11,'rejected-worker','Delivered'),
                    ('run-reviewable',1,11,'reviewable-worker','Delivered');
                 INSERT INTO manager_task_evaluation(background_task_id,outcome,created_at) VALUES
                    ('run-discarded','discarded',12),('run-rejected','rejected',12);",
            )
        })
        .unwrap();
    let work = store.agent_move_delegated_work("owner").unwrap();
    assert_eq!(work.total, 1);
    assert_eq!(work.items[0].kind, DelegatedWorkKind::DeliveryReview);
    assert_eq!(work.items[0].id, "reviewable");
}
