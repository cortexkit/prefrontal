use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::ask::{
    store::AskStore,
    types::{PersistAnswerResult, RecordAskInput},
};

fn fresh_store(name: &str) -> AlfonsoCoreStore {
    let scratch = ScratchDir::new(name);
    let store = open_migrated_for_tests(&dev_descriptor(
        name,
        scratch.path().join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store.with_test_scratch(scratch)
}

fn input(id: &str) -> RecordAskInput {
    serde_json::from_value(json!({"requestID":id,"recipientKind":"parent_session","askerSessionID":format!("session-{id}"),
        "taskID":format!("task-{id}"),"parentSessionID":"parent","question":"Pick?","blocking":true,"askedAt":1})).unwrap()
}

fn record(store: &AlfonsoCoreStore, id: &str, key: &str) {
    store
        .record_held_worker_ask(
            &input(id),
            &[],
            &[],
            1024,
            &HeldWorkerAsk {
                call_key: key,
                scope: ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
}

#[test]
fn large_worker_ask_body_is_prepared_before_writer_checkout() {
    use crate::inbox::adopt_b::ASK_WAKE_PREPARATION_WRITER_HELD;

    let store = fresh_store("held-ask-writer-checkout");
    store.with_conn(|conn| conn.execute(
        "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated)
         VALUES ('parent-task','parent','running',1,1)", [],
    )).unwrap();
    let mut ask = input("large");
    ask.context = Some("Review \"this\" branch.\n".repeat(150_000));
    let size = ask.context.as_ref().unwrap().len();

    ASK_WAKE_PREPARATION_WRITER_HELD.take();
    store
        .record_held_worker_ask(
            &ask,
            &[],
            &[],
            1024,
            &HeldWorkerAsk {
                call_key: "lineage:large",
                scope: ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
    assert_eq!(
        ASK_WAKE_PREPARATION_WRITER_HELD.take(),
        [false],
        "expected one wake notice preparation with no writer held"
    );

    assert!(store.task_has_held_worker_ask("task-large").unwrap());
    store.with_read(|conn| {
        let (source, receipt): (String, String) = conn.query_row(
            "SELECT i.source_json, r.equality_hash FROM inbox_item i JOIN inbox_receipt r ON r.item_id=i.item_id
             WHERE i.family='ask_wake' AND json_extract(i.source_json,'$.key')='large'", [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let source: Value = serde_json::from_str(&source).unwrap();
        assert!(source["full_text"].as_str().unwrap().ends_with("\n}"));
        assert!(source["full_text"].as_str().unwrap().len() >= size);
        assert_eq!(source["currentness"]["thread_revision"], 0);
        assert_eq!(receipt.len(), 64);
        Ok(())
    }).unwrap();
}

#[test]
fn held_result_bus_wakes_use_nonrepeating_result_seq_only_for_broca() {
    let store = fresh_store("held-bus-wakes");
    // Ordinary asks have no Broca-held result, hence no stream wake.
    store.record(&input("ordinary")).unwrap();
    store.persist_answer("ordinary", "answer", 2).unwrap();
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT COUNT(*) FROM bus_outbox WHERE family='late_result'",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
    for (id, key, expected_seq) in [("one", "lineage:one", 1), ("two", "lineage:two", 2)] {
        record(&store, id, key);
        store.persist_answer(id, "private answer", 2).unwrap();
        let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 3).unwrap();
        assert_eq!(reply.cursor.seq, expected_seq);
        let row = store
            .bus_lookup(&format!("late_result:broca:{expected_seq}"))
            .unwrap()
            .unwrap();
        assert_eq!(row.family, "late_result");
        assert_eq!(
            row.payload_json,
            Some(format!("{{\"seq\":{expected_seq}}}"))
        );
        assert_eq!(row.object_key, expected_seq.to_string());
        store.ack_held_worker_ask_results(expected_seq).unwrap();
    }
    let rows: Vec<String> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT msg_id FROM bus_outbox WHERE family='late_result' ORDER BY outbox_seq",
            )?
            .query_map([], |r| r.get(0))?
            .collect()
        })
        .unwrap();
    assert_eq!(rows, ["late_result:broca:1", "late_result:broca:2"]);
}

#[test]
fn held_result_and_answer_roll_back_if_bus_enqueue_fails() {
    let store = fresh_store("held-bus-atomic");
    record(&store, "one", "lineage:one");
    store.with_conn(|conn| conn.execute_batch("CREATE TRIGGER reject_late_wake BEFORE INSERT ON bus_outbox WHEN NEW.family='late_result' BEGIN SELECT RAISE(ABORT,'reject'); END;")).unwrap();
    assert!(store.persist_answer("one", "answer", 2).is_err());
    assert_eq!(store.get("one").unwrap().unwrap().answered_at, None);
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT COUNT(*) FROM held_worker_ask_result",
                [],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

#[test]
fn held_worker_ask_pending_and_unacked_answer_survive_reopen() {
    let scratch = ScratchDir::new("held-worker-reopen");
    let descriptor = dev_descriptor(
        "held-worker-reopen",
        scratch.path().join("store.sqlite").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    record(&store, "ask-one", "lineage:7");
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert!(store.task_has_held_worker_ask("task-ask-one").unwrap());
    store
        .persist_answer("ask-one", "project route", 20)
        .unwrap();
    let (_, before) = store.held_worker_ask_results("first", 0, 100, 21).unwrap();
    assert_eq!(before.entries.len(), 1);
    assert_eq!(before.entries[0].call_key, "lineage:7");
    assert_eq!(before.entries[0].custodian, BROCA);
    assert_eq!(
        before.entries[0].result.as_ref().unwrap()["content"][0]["text"],
        "project route"
    );
    assert!(store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", "ask-one")
        .unwrap()
        .is_none());
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let (_, after) = store.held_worker_ask_results("second", 0, 100, 22).unwrap();
    assert_eq!(after.entries, before.entries);
    assert!(store.task_has_held_worker_ask("task-ask-one").unwrap());
    assert_eq!(
        store.ack_held_worker_ask_results(after.cursor.seq).unwrap(),
        vec!["lineage:7".to_string()]
    );
    assert!(store
        .ack_held_worker_ask_results(after.cursor.seq)
        .unwrap()
        .is_empty());
    let (head, empty) = store.held_worker_ask_results("second", 0, 100, 23).unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(head, after.cursor.seq);
    assert!(!store.task_has_held_worker_ask("task-ask-one").unwrap());
}

#[test]
fn held_worker_ask_withdraw_cancels_only_unresolved_asks() {
    let store = fresh_store("held-withdraw");
    for (id, key, answered) in [("before", "lineage:1", false), ("after", "lineage:2", true)] {
        record(&store, id, key);
        if answered {
            store.persist_answer(id, "answer", 2).unwrap();
        }
        let before = store.get(id).unwrap().unwrap();
        let withdrawal = store.withdraw_held_worker_ask(key, 3).unwrap();
        assert_eq!(store.withdraw_held_worker_ask(key, 4).unwrap(), withdrawal);
        let after = store.get(id).unwrap().unwrap();
        if answered {
            let WithdrawAnswer::Completed {
                result: CompletedResult::Retained(result),
            } = withdrawal
            else {
                panic!("expected a retained result, got {withdrawal:?}");
            };
            assert_eq!(result["content"][0]["text"], "answer");
            assert_eq!(after, before);
        } else {
            assert_eq!(withdrawal, WithdrawAnswer::Withdrawn);
            assert!(matches!(
                store.persist_answer(id, "late answer", 5).unwrap(),
                PersistAnswerResult::Canceled(_)
            ));
            assert_eq!(after.canceled_at, Some(3));
        }
    }
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 6).unwrap();
    assert_eq!(reply.entries.len(), 1);
    assert_eq!(reply.entries[0].call_key, "lineage:2");
}

#[test]
fn held_worker_ask_cancel_and_auto_proceed_reuse_legacy_results() {
    let store = fresh_store("held-resolutions");
    record(&store, "cancel", "lineage:3");
    store
        .mark_pending_canceled_by_request_id("cancel", 2)
        .unwrap();
    assert!(matches!(
        store.persist_answer("cancel", "late", 3).unwrap(),
        PersistAnswerResult::Canceled(_)
    ));
    record(&store, "proceed", "lineage:4");
    store.mark_auto_proceeded("proceed", 2).unwrap();
    let cancel = store.withdraw_held_worker_ask("lineage:3", 4).unwrap();
    let proceed = store.withdraw_held_worker_ask("lineage:4", 4).unwrap();
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 5).unwrap();
    assert_eq!(reply.entries.len(), 2);
    for (answer, entry) in [(cancel, &reply.entries[0]), (proceed, &reply.entries[1])] {
        assert_eq!(
            answer,
            WithdrawAnswer::Completed {
                result: CompletedResult::Retained(entry.result.clone().unwrap()),
            }
        );
    }
    assert_eq!(
        reply.entries[0].result.as_ref().unwrap(),
        &json!({"content":[{"type":"text","text":CANCELLED_PROCEED_TEXT}],"isError":false})
    );
    assert_eq!(
        reply.entries[1].result.as_ref().unwrap(),
        &json!({"content":[{"type":"text","text":"Proceed with your best judgment."}],"isError":false,
        "structuredContent":{"request_id":"proceed","answer":"Proceed with your best judgment."}})
    );
    assert!(store.task_has_held_worker_ask("task-cancel").unwrap());
}

#[test]
fn held_worker_ask_withdraw_settles_unpublished_answer() {
    let store = fresh_store("held-withdraw-unpublished-answer");
    record(&store, "unpublished", "lineage:unpublished");
    store.with_conn(|conn| conn.execute(
        "UPDATE ask_requests SET answer='durable answer',answered_at=2 WHERE request_id='unpublished'", []
    )).unwrap();
    let WithdrawAnswer::Completed {
        result: CompletedResult::Retained(result),
    } = store
        .withdraw_held_worker_ask("lineage:unpublished", 3)
        .unwrap()
    else {
        panic!("withdrawing an answered ask must return the retained answer");
    };
    assert_eq!(result["content"][0]["text"], "durable answer");
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 4).unwrap();
    assert_eq!(reply.entries.len(), 1);
    assert_eq!(reply.entries[0].result.as_ref(), Some(&result));
}

#[test]
fn held_worker_ask_feed_pages_and_partial_ack_preserve_unacked_entries() {
    let store = fresh_store("held-pages");
    for n in 0..3 {
        let id = format!("ask-{n}");
        record(&store, &id, &format!("lineage:{n}"));
        store.persist_answer(&id, "answer", 2).unwrap();
    }
    let (_, first) = store.held_worker_ask_results("inc", 0, 1, 3).unwrap();
    assert_eq!(first.entries.len(), 1);
    assert!(first.more);
    store.ack_held_worker_ask_results(first.cursor.seq).unwrap();
    let (_, rest) = store
        .held_worker_ask_results("inc", first.cursor.seq, 100, 4)
        .unwrap();
    assert_eq!(rest.entries.len(), 2);
    assert!(!rest.more);
    assert_eq!(rest.entries[0].call_key, "lineage:1");
}

#[test]
fn held_worker_ask_pull_publishes_consumed_answer_after_restart() {
    let store = fresh_store("held-consumed-answer");
    record(&store, "earlier", "lineage:earlier");
    store.persist_answer("earlier", "first", 2).unwrap();
    let (_, first) = store.held_worker_ask_results("old", 0, 100, 3).unwrap();
    store.ack_held_worker_ask_results(first.cursor.seq).unwrap();
    let (_, empty) = store.held_worker_ask_results("new", 0, 100, 4).unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.cursor.seq, first.cursor.seq);
    record(&store, "consumed", "lineage:consumed");
    store.with_conn(|conn| conn.execute(
        "UPDATE ask_requests SET answer='durable answer',answered_at=5,consumed_at=5,resolution_at=5 WHERE request_id='consumed'", []
    )).unwrap();
    let (_, next) = store
        .held_worker_ask_results("new", empty.cursor.seq, 100, 6)
        .unwrap();
    assert_eq!(next.entries.len(), 1);
    assert!(next.cursor.seq > empty.cursor.seq);
    assert_eq!(
        next.entries[0].result.as_ref().unwrap()["content"][0]["text"],
        "durable answer"
    );
    let (_, replay) = store
        .held_worker_ask_results("restarted", 0, 100, 7)
        .unwrap();
    assert_eq!(replay.entries, next.entries);
}

#[test]
fn held_worker_ask_cancellation_outlives_ask_retention_until_published() {
    let store = fresh_store("held-retention");
    record(&store, "retained", "lineage:retained");
    store
        .mark_pending_canceled_by_request_id("retained", 2)
        .unwrap();
    assert_eq!(store.prune_resolved_asks(100, 10).unwrap(), 0);
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 101).unwrap();
    assert_eq!(reply.entries.len(), 1);
    assert_eq!(
        reply.entries[0].result.as_ref().unwrap(),
        &cancelled_result()
    );
    assert_eq!(store.prune_resolved_asks(200, 10).unwrap(), 1);
    let (_, replay) = store.held_worker_ask_results("inc", 0, 100, 201).unwrap();
    assert_eq!(replay.entries, reply.entries);
    assert!(store.task_has_held_worker_ask("task-retained").unwrap());
}

#[test]
fn held_worker_ask_atomic_completion_claim_waits_for_ack() {
    use prefrontal_core::manager::{
        store::TaskCasOutcome, ManagerTaskStore, RecordTaskInput, TaskStateUpdate,
    };
    let store = fresh_store("held-completion");
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "task-completion".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    record(&store, "completion", "lineage:completion");
    store.persist_answer("completion", "answer", 2).unwrap();
    let update = TaskStateUpdate {
        task_state: Some("completing".into()),
        ..Default::default()
    };
    assert!(matches!(
        store
            .claim_completing("task-completion", &update, task.row_version, 100, 101)
            .unwrap(),
        TaskCasOutcome::Lost
    ));
    let (_, reply) = store.held_worker_ask_results("inc", 0, 100, 102).unwrap();
    store.ack_held_worker_ask_results(reply.cursor.seq).unwrap();
    assert!(matches!(
        store
            .claim_completing("task-completion", &update, task.row_version, 100, 103)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

#[test]
fn held_worker_ask_follow_up_claim_supersedes_only_unanswered_calls() {
    use prefrontal_core::manager::{
        store::TaskCasOutcome, task_record::FinalizationIntentSpec, ManagerTaskStore,
        RecordTaskInput, TaskStateUpdate,
    };
    for custody in ["held", "withdrawn", "published"] {
        let store = fresh_store(&format!("held-follow-up-{custody}"));
        let task_id = "task-follow-up";
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session(task_id, "worker", task.row_version, 1)
            .unwrap();
        for id in ["answered", "auto", "pending"] {
            let mut ask = input(id);
            ask.task_id = Some(task_id.into());
            store
                .record_held_worker_ask(
                    &ask,
                    &[],
                    &[],
                    1024,
                    &HeldWorkerAsk {
                        call_key: id,
                        scope: ScopeIdentity {
                            owner: prefrontal_core::module_name!("reserved:", "").into(),
                            scope_ref: "0123456789abcdef0123456789abcdef".into(),
                            scope_epoch: 1,
                        },
                    },
                )
                .unwrap();
            if id == "answered" {
                store.persist_answer(id, "keep this answer", 2).unwrap();
            } else if id == "auto" {
                store.mark_auto_proceeded(id, 2).unwrap();
            }
        }
        if custody == "withdrawn" {
            assert_eq!(
                store.withdraw_held_worker_ask("pending", 2).unwrap(),
                WithdrawAnswer::Withdrawn,
            );
        }
        let task = store.get_task(task_id).unwrap().unwrap();
        store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    task_state: Some("completed".into()),
                    ..Default::default()
                },
                task.row_version,
                3,
            )
            .unwrap();
        let task = store.get_task(task_id).unwrap().unwrap();
        if custody == "published" {
            store.held_worker_ask_results("old", 0, 100, 3).unwrap();
        }
        let before = store.get("pending").unwrap().unwrap();
        assert!(store.task_has_ended_held_worker_ask(task_id).unwrap());
        let answered = store.get("answered").unwrap().unwrap();
        let auto = store.get("auto").unwrap().unwrap();
        let intent = FinalizationIntentSpec {
            effect_id: "follow-up".into(),
            effect_type: "prompt_session".into(),
            target_session: Some("worker".into()),
            owner_provider: "broca".into(),
            intent_epoch: 0,
            transport: None,
            payload_json: "{}".into(),
            next_reconcile_at: 10,
            reconcile_deadline: None,
        };
        assert!(matches!(
            store
                .claim_follow_up(task_id, task.row_version + 1, &intent, 10)
                .unwrap(),
            TaskCasOutcome::Lost
        ));
        assert_eq!(
            store.get("pending").unwrap().unwrap(),
            before,
            "{custody}: refused claim changed the ask"
        );
        assert!(matches!(
            store
                .claim_follow_up(task_id, task.row_version, &intent, 10)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        let closed = store.get("pending").unwrap().unwrap();
        let resolution: String = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT resolution FROM ask_requests WHERE request_id='pending'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(resolution, "execution_superseded");
        assert_eq!(closed.canceled_at, before.canceled_at.or(Some(10)));
        assert!(closed.answered_at.is_none());
        assert!(store.get_active_for_task(task_id).unwrap().is_none());
        assert!(!store.task_has_ended_held_worker_ask(task_id).unwrap());
        assert_eq!(store.get("answered").unwrap().unwrap(), answered);
        assert_eq!(store.get("auto").unwrap().unwrap(), auto);
        let (_, feed) = store.held_worker_ask_results("new", 0, 100, 11).unwrap();
        assert!(feed.entries.iter().all(|entry| entry.call_key != "pending"));
    }
}
