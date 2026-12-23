use super::*;
use crate::ask::KeepForLaterChange;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_core::ask::store::AskStore;
use serde_json::Value;

const START: i64 = 10_000;
const FIRST: i64 = START + 3 * DAY_MS;

fn record(store: &AlfonsoCoreStore, id: &str, session: &str, at: i64) {
    let input = serde_json::from_value(json!({
        "requestID": id, "recipientKind": "user", "askerSessionID": session,
        "askedAt": at, "question": "Which name should the settings screen use?",
    }))
    .unwrap();
    store.record(&input).unwrap();
}

fn digests(store: &AlfonsoCoreStore, at: i64) -> BTreeMap<String, Value> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT target_id,source_json FROM inbox_item
          WHERE family=?1 AND target_kind='head' AND created_at_ms=?2",
            )?
            .query_map(params![FAMILY, at], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .map(|pair| {
                let (agent, source) = pair?;
                Ok((
                    agent,
                    serde_json::from_str::<Value>(&source).unwrap()["asks"].clone(),
                ))
            })
            .collect()
        })
        .unwrap()
}

fn finished_worker_ask(store: &AlfonsoCoreStore) {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "done".into(),
                parent_session_id: Some("ses_parent".into()),
                status_snapshot: "completed".into(),
                task_state: Some("completed".into()),
                ..Default::default()
            },
            START,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET session_id='ses_worker' WHERE background_task_id='done'",
                [],
            )
        })
        .unwrap();
    record(store, "worker-ask", "ses_worker", START);
}

#[test]
fn stale_user_asks_terminal_refusal_waits_until_the_next_interval() {
    let dir = ScratchDir::new("stale-user-ask-terminal-refusal");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-terminal-refusal",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    finished_worker_ask(&store);

    let before = store.writer_access_call_count();
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 0);
    assert_eq!(store.writer_access_call_count() - before, 1);
    for offset in [30_000, 60_000, 90_000, DAY_MS - 1] {
        assert_eq!(
            store.enqueue_stale_user_ask_nudges(FIRST + offset).unwrap(),
            0
        );
        assert_eq!(
            store.writer_access_call_count() - before,
            1,
            "at {offset} ms"
        );
    }
    store
        .with_read(|conn| {
            let (alarms, items): (i64, i64) = conn.query_row(
                "SELECT (SELECT COUNT(*) FROM inbox_alarm
                         WHERE kind='stale_user_ask_refused_target_terminal'),
                        (SELECT COUNT(*) FROM inbox_item WHERE family=?1)",
                [FAMILY],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!((alarms, items), (1, 0));
            let clock: (String, String, i64) = conn.query_row(
                "SELECT target_kind,target_id,at_ms FROM ask_stale_nudge WHERE request_id='worker-ask'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            assert_eq!(clock, ("worker".into(), "done".into(), FIRST));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.enqueue_stale_user_ask_nudges(FIRST + DAY_MS).unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count() - before, 2);
}

#[test]
fn stale_user_asks_remind_the_finished_workers_parent_head() {
    let dir = ScratchDir::new("stale-user-ask-parent-head");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-parent-head",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    finished_worker_ask(&store);
    store
        .register_inbox_test_head("parent", "opencode", "ses_parent")
        .unwrap();

    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 1);
    assert_eq!(
        digests(&store, FIRST)["parent"],
        json!([{"id":"worker-ask", "question":"Which name should the settings screen use?", "age_ms":3*DAY_MS}])
    );
    let before = store.writer_access_call_count();
    assert_eq!(
        store.enqueue_stale_user_ask_nudges(FIRST + 30_000).unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count(), before);
}

#[test]
fn stale_user_asks_finished_worker_parent_can_update_and_dismiss() {
    use crate::{UpdateUserAskInput, UpdateUserAskResult};
    use prefrontal_core::ask::types::ResolveUserAskResult;

    let dir = ScratchDir::new("stale-user-ask-parent-actions");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-parent-actions",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    finished_worker_ask(&store);
    for (head, session) in [("parent", "ses_parent"), ("other", "ses_other")] {
        store
            .register_inbox_test_head(head, "opencode", session)
            .unwrap();
    }
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 1);
    let mut update = UpdateUserAskInput {
        request_id: "worker-ask".into(),
        asker_session_id: "ses_other".into(),
        question: "Which name should we use now?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        default_decision: None,
        options: None,
        answer_kind: None,
        urgency: None,
        silence_policy: None,
        attachments: None,
        artifact_ids: None,
        at: FIRST + 1,
    };
    assert_eq!(
        store.update_user_ask(&update, 0).unwrap(),
        UpdateUserAskResult::NotAsker
    );
    assert!(matches!(
        store
            .resolve_user_ask("worker-ask", "ses_other", None, FIRST + 1)
            .unwrap(),
        ResolveUserAskResult::NotFound
    ));

    store.with_conn(|conn| conn.execute("UPDATE manager_task SET task_state='running', status_snapshot='running' WHERE background_task_id='done'", [])).unwrap();
    update.asker_session_id = "ses_parent".into();
    assert_eq!(
        store.update_user_ask(&update, 0).unwrap(),
        UpdateUserAskResult::NotAsker
    );
    assert!(matches!(
        store
            .resolve_user_ask("worker-ask", "ses_parent", None, FIRST + 1)
            .unwrap(),
        ResolveUserAskResult::NotFound
    ));
    update.asker_session_id = "ses_worker".into();
    assert!(matches!(
        store.update_user_ask(&update, 0).unwrap(),
        UpdateUserAskResult::Updated(_)
    ));
    record(&store, "worker-dismiss", "ses_worker", START);
    assert!(matches!(
        store
            .resolve_user_ask("worker-dismiss", "ses_worker", None, FIRST + 1)
            .unwrap(),
        ResolveUserAskResult::Ok(_)
    ));

    store.with_conn(|conn| conn.execute("UPDATE manager_task SET task_state='completed', status_snapshot='completed' WHERE background_task_id='done'", [])).unwrap();
    update.asker_session_id = "ses_parent".into();
    update.question = "Which name is final?".into();
    assert!(matches!(
        store.update_user_ask(&update, 0).unwrap(),
        UpdateUserAskResult::Updated(_)
    ));
    assert!(matches!(
        store
            .resolve_user_ask("worker-ask", "ses_parent", None, FIRST + 2)
            .unwrap(),
        ResolveUserAskResult::Ok(_)
    ));
}

#[test]
fn stale_user_asks_skip_writer_until_a_digest_is_due() {
    let dir = ScratchDir::new("stale-user-ask-writer-budget");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-writer-budget",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let assert_quiet = |now| {
        let before = store.writer_access_call_count();
        assert_eq!(store.enqueue_stale_user_ask_nudges(now).unwrap(), 0);
        assert_eq!(store.writer_access_call_count() - before, 0, "at {now}");
    };

    assert_quiet(FIRST);
    record(&store, "pending", "ses_alpha", START);
    assert_quiet(FIRST - 1);
    assert_quiet(FIRST);
    store
        .register_inbox_test_head("alpha", "opencode", "ses_alpha")
        .unwrap();

    let before = store.writer_access_call_count();
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 1);
    assert_eq!(store.writer_access_call_count() - before, 1);
    record(&store, "newly-stale", "ses_alpha", START + 1);
    assert_quiet(FIRST + 1);
}

#[test]
fn stale_user_asks_recheck_preflight_inside_writer() {
    let dir = ScratchDir::new("stale-user-ask-writer-recheck");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-writer-recheck",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    record(&store, "pending", "ses_alpha", START);
    store
        .register_inbox_test_head("alpha", "opencode", "ses_alpha")
        .unwrap();
    assert!(store.with_read(|conn| has_due(conn, FIRST)).unwrap());

    store
        .with_board_input(|conn| {
            conn.execute(
                "UPDATE ask_requests SET canceled_at=?1 WHERE request_id='pending'",
                [FIRST],
            )
        })
        .unwrap();
    assert_eq!(store.write_stale_user_ask_nudges(FIRST).unwrap(), 0);
    assert!(digests(&store, FIRST).is_empty());
}

#[test]
fn stale_user_asks_cross_three_days_since_latest_question_activity() {
    let dir = ScratchDir::new("stale-user-ask-threshold");
    let store = open_migrated_for_tests(&dev_descriptor(
        "stale-user-ask-threshold",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    for (id, offset) in [
        ("original", 0),
        ("updated", 10),
        ("appended", 20),
        ("clarified", 30),
    ] {
        record(&store, id, "ses_alpha", START);
        store.with_board_input(|conn| {
            match id {
                "updated" => conn.execute("UPDATE ask_requests SET updated_at=?2 WHERE request_id=?1", params![id,START+offset])?,
                "appended" | "clarified" => conn.execute("UPDATE ask_requests SET thread_json=?2 WHERE request_id=?1", params![id,
                    json!([{"who":if id == "appended" {"asker"} else {"user"}, "atMs":START+offset,"text":"Which name should the settings screen use?"}]).to_string()])?,
                _ => 0,
            };
            Ok(())
        }).unwrap();
    }
    store
        .register_inbox_test_head("alpha", "opencode", "ses_alpha")
        .unwrap();
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST - 1).unwrap(), 0);
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 1);
    assert_eq!(
        digests(&store, FIRST)["alpha"],
        json!([{"id":"original", "question":"Which name should the settings screen use?", "age_ms":3*DAY_MS}])
    );
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST + 30).unwrap(), 0);
    assert_eq!(
        store.enqueue_stale_user_ask_nudges(FIRST + DAY_MS).unwrap(),
        1
    );
    assert_eq!(
        digests(&store, FIRST + DAY_MS)["alpha"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ask| ask["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["appended", "clarified", "original", "updated"]
    );
}

#[test]
fn stale_user_asks_group_per_asker_and_keep_daily_cadence_after_restart() {
    let dir = ScratchDir::new("stale-user-ask-restart");
    let descriptor = dev_descriptor(
        "stale-user-ask-restart",
        dir.join("db.sqlite").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    for (id, session) in [
        ("a1", "ses_alpha"),
        ("a2", "ses_alpha"),
        ("b1", "ses_beta"),
        ("kept", "ses_alpha"),
        ("resolved", "ses_alpha"),
        ("closed", "ses_beta"),
    ] {
        record(&store, id, session, START);
    }
    store
        .set_ask_keep_for_later("kept", KeepForLaterChange::Keep(None), START + 1)
        .unwrap();
    store
        .with_board_input(|conn| {
            conn.execute_batch(
                "UPDATE ask_requests SET resolution_at=2 WHERE request_id='resolved';
        UPDATE ask_requests SET canceled_at=2 WHERE request_id='closed';",
            )
        })
        .unwrap();
    for (agent, session) in [("alpha", "ses_alpha"), ("beta", "ses_beta")] {
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
    }
    assert_eq!(store.enqueue_stale_user_ask_nudges(FIRST).unwrap(), 2);
    let groups = digests(&store, FIRST);
    assert_eq!(
        groups["alpha"],
        json!([
            {"id":"a1", "question":"Which name should the settings screen use?", "age_ms":3*DAY_MS},
            {"id":"a2", "question":"Which name should the settings screen use?", "age_ms":3*DAY_MS}
        ])
    );
    assert_eq!(
        groups["beta"],
        json!([{"id":"b1", "question":"Which name should the settings screen use?", "age_ms":3*DAY_MS}])
    );

    store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM cortexkit_schema_version WHERE namespace='ask' AND version=49",
                [],
            )
        })
        .unwrap();
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(
        store
            .enqueue_stale_user_ask_nudges(FIRST + DAY_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        store.enqueue_stale_user_ask_nudges(FIRST + DAY_MS).unwrap(),
        2
    );
    assert_eq!(
        digests(&store, FIRST + DAY_MS)["alpha"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        digests(&store, FIRST + DAY_MS)["beta"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store.enqueue_stale_user_ask_nudges(FIRST + DAY_MS).unwrap(),
        0
    );
}
