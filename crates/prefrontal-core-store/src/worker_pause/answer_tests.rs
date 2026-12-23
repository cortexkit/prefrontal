use crate::held_worker_ask::HeldWorkerAsk;
use cortexkit_role_tool_provider::scope::ScopeIdentity;
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use serde_json::json;

fn parent_ask(request_id: &str, asked_at: i64) -> RecordAskInput {
    serde_json::from_value(json!({
        "requestID": request_id, "recipientKind": "parent_session",
        "askerSessionID": "worker-session", "taskID": "bg_worker",
        "parentSessionID": "head", "ownerInstanceID": "worker-owner", "question": "Which design?",
        "blocking": true, "askedAt": asked_at
    }))
    .unwrap()
}

fn worker_with_consumed_held_answer() -> (crate::ScratchDir, crate::AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("paused-task-answers");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "paused-task-answers",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_worker".into(),
                parent_session_id: Some("head".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store
        .set_task_session("bg_worker", "worker-session", task.row_version, 1)
        .unwrap();

    store
        .record_held_worker_ask(
            &parent_ask("ask-early", 2),
            &[],
            &[],
            1024,
            &HeldWorkerAsk {
                call_key: "lineage:early",
                scope: ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
    store.persist_answer("ask-early", "design B", 3).unwrap();
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 4).unwrap();
    assert_eq!(reply.entries.len(), 1);
    store.ack_held_worker_ask_results(reply.cursor.seq).unwrap();
    let handed = store.get("ask-early").unwrap().unwrap();
    assert!(handed.consumed_at.is_some_and(|at| at < 10));
    let delivered_at: Option<i64> = store
        .with_read(|c| {
            c.query_row(
                "SELECT delivered_at FROM ask_requests WHERE request_id='ask-early'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(delivered_at, None);

    (scratch, store)
}

#[test]
fn paused_answers_exclude_a_consumed_held_answer_but_include_an_undelivered_answer() {
    let (_scratch, store) = worker_with_consumed_held_answer();
    store.record(&parent_ask("ask-pending", 5)).unwrap();
    assert!(store
        .record_task_pause("bg_worker", "head", "hold", None, 10)
        .unwrap());
    assert!(store
        .paused_task_answer_ids("bg_worker")
        .unwrap()
        .is_empty());

    store.persist_answer("ask-pending", "design C", 11).unwrap();
    assert_eq!(
        store.paused_task_answer_ids("bg_worker").unwrap(),
        ["ask-pending"],
    );

    assert!(store
        .mark_consumed_by("ask-pending", 12, Some("legacy"))
        .unwrap());
    assert_eq!(
        store.paused_task_answer_ids("bg_worker").unwrap(),
        ["ask-pending"]
    );
}

#[test]
fn parent_revival_page_skips_the_consumed_answer_even_when_it_is_older() {
    let (_scratch, store) = worker_with_consumed_held_answer();
    store.record(&parent_ask("ask-pending", 5)).unwrap();
    store.persist_answer("ask-pending", "design C", 6).unwrap();

    let page = store.list_parent_delivery_page(1, None, 7).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].request_id, "ask-pending");
}

#[test]
fn parent_revival_page_does_not_walk_consumed_history() {
    use crate::ask::PARENT_DELIVERY_PAGE_SQL;
    use rusqlite::{params, StatementStatus};

    let (_scratch, store) = worker_with_consumed_held_answer();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4000)
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,
                                      blocking,asked_at,answered_at,consumed_at)
             SELECT 'held-'||i,'parent_session','worker','task-old','q',1,1,1,i FROM n;",
            )
        })
        .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();

    let now = 130_000;
    let assert_budget = |expected| {
        store
            .with_read(|conn| {
                let mut query = conn.prepare(PARENT_DELIVERY_PAGE_SQL)?;
                let mut count = 0;
                {
                    let mut rows = query.query(params![200, now, None::<i64>, None::<&str>])?;
                    while rows.next()?.is_some() {
                        count += 1;
                    }
                }
                assert_eq!(count, expected);
                let steps = query.get_status(StatementStatus::VmStep);
                assert!(
                    steps < 250,
                    "parent revival visited history: {steps} VM steps"
                );
                Ok(())
            })
            .unwrap();
    };
    assert!(store
        .list_parent_delivery_page(200, None, now)
        .unwrap()
        .is_empty());
    assert_budget(0);

    store
        .record_task_pause("bg_worker", "head", "hold", None, 10)
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,
                                  blocking,asked_at,answered_at,consumed_at,claimed_at)
         VALUES ('a-expired','parent_session','worker','task-live','q',1,1,5,9999,9999),
                ('b-pending','parent_session','worker','task-live','q',1,1,5,NULL,NULL),
                ('c-unexpired','parent_session','worker','task-live','q',1,1,5,10000,10000),
                ('d-paused','parent_session','worker','bg_worker','q',1,1,5,NULL,NULL);"
    )
        })
        .unwrap();
    assert_budget(2);
    let first = store.list_parent_delivery_page(1, None, now).unwrap();
    assert_eq!(first[0].request_id, "a-expired");
    let next = store
        .list_parent_delivery_page(200, Some((5, "a-expired")), now)
        .unwrap();
    let ids: Vec<_> = next.iter().map(|ask| ask.request_id.as_str()).collect();
    assert_eq!(ids, ["b-pending"]);
}

#[test]
fn answer_sweeps_skip_held_feed_consumption_but_keep_expired_claims() {
    let (_scratch, store) = worker_with_consumed_held_answer();
    store.record(&parent_ask("ask-pending", 5)).unwrap();
    store.persist_answer("ask-pending", "design C", 6).unwrap();
    assert!(store
        .mark_consumed_by("ask-pending", 7, Some("legacy"))
        .unwrap());

    for candidates in [
        store.list_answered_unconsumed(None).unwrap(),
        store
            .list_answered_unconsumed(Some("worker-owner"))
            .unwrap(),
        store
            .list_answered_unconsumed_for_recipient("parent_session", 1)
            .unwrap(),
    ] {
        let ids: Vec<_> = candidates
            .iter()
            .map(|ask| ask.request_id.as_str())
            .collect();
        assert_eq!(ids, ["ask-pending"]);
    }
}
