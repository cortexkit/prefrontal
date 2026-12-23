use super::*;

fn resolved_store() -> AlfonsoCoreStore {
    let store = super::tests::fresh_store("drains-resolved-user-asks");
    store
        .with_conn(|c| {
            let mut insert = c.prepare(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,
                answered_at,canceled_at,delivered_at,operator_dismissed,resolution,claimed_at)
             VALUES(?1,?2,'session-a','Which option?',1,?3,?4,?5,?6,?7,?8)",
        )?;
            for (id, recipient, answered, canceled, delivered, dismissed, resolution, claimed) in [
                ("answer-b", "user", Some(20), None, None, 0, None, None),
                ("answer-a", "user", Some(20), None, None, 0, None, None),
                (
                    "dismissed",
                    "user",
                    None,
                    Some(10),
                    None,
                    1,
                    Some("dismissed"),
                    None,
                ),
                ("stale", "user", Some(30), None, None, 0, None, Some(1)),
                (
                    "claimed",
                    "user",
                    Some(2),
                    None,
                    None,
                    0,
                    None,
                    Some(1_000_000),
                ),
                ("delivered", "user", Some(2), None, Some(3), 0, None, None),
                (
                    "canceled",
                    "user",
                    Some(2),
                    Some(3),
                    None,
                    0,
                    Some("canceled"),
                    None,
                ),
                (
                    "not-operator-dismissed",
                    "user",
                    None,
                    Some(2),
                    None,
                    0,
                    Some("dismissed"),
                    None,
                ),
                ("pending", "user", None, None, None, 0, None, None),
                (
                    "parent",
                    "parent_session",
                    Some(2),
                    None,
                    None,
                    0,
                    None,
                    None,
                ),
            ] {
                insert.execute(params![
                    id, recipient, answered, canceled, delivered, dismissed, resolution, claimed
                ])?;
            }
            Ok(())
        })
        .unwrap();
    store
}

#[test]
fn drains_resolved_user_asks_use_reader_and_preserve_delivery_order() {
    let _clock = crate::InjectedClock::set(1_000_000);
    let store = resolved_store();
    let held = store.write_ledger_gate.lock().unwrap();
    let rows = std::thread::scope(|scope| {
        let (send, receive) = std::sync::mpsc::channel();
        let store = &store;
        scope.spawn(move || {
            let _clock = crate::InjectedClock::set(1_000_000);
            let _ = send.send(store.list_resolved_unconsumed_user_asks(200));
        });
        let result = receive.recv_timeout(std::time::Duration::from_secs(2));
        // Release before asserting so a regression cannot strand the scoped thread.
        drop(held);
        result
            .expect("delivery discovery must not wait for the writer")
            .unwrap()
    });
    assert_eq!(
        rows.iter()
            .map(|ask| ask.request_id.as_str())
            .collect::<Vec<_>>(),
        ["dismissed", "answer-a", "answer-b", "stale"]
    );
    assert_eq!(
        store.list_resolved_unconsumed_user_asks(1).unwrap()[0].request_id,
        "dismissed"
    );
    assert_eq!(
        store.list_resolved_unconsumed_user_asks(0).unwrap().len(),
        1
    );
}

#[test]
fn drains_resolved_user_asks_page_keeps_answers_after_skipped_purposes() {
    let store = super::tests::fresh_store("drains-skipped-user-asks");
    store.with_conn(|c| c.execute_batch(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<131)
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,
                                  blocking,answer_kind,silence_policy_json,purpose)
         SELECT 'answer-'||x,'user','session-a','Which option?',0,x,1,'free_form','{\"mode\":\"block\"}',
           CASE WHEN x=131 THEN 'general' WHEN x<=128 THEN 'campaign_approval'
                ELSE 'provider_consent' END FROM n;
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,purpose)
         VALUES('hire','user','session-a','Hire?',0,1,'hire_decision');",
    )).unwrap();
    let page = store.list_resolved_unconsumed_user_asks(128).unwrap();
    assert_eq!(
        page.iter()
            .map(|ask| ask.request_id.as_str())
            .collect::<Vec<_>>(),
        ["answer-131"],
    );
}

#[test]
fn drains_resolved_user_asks_index_excludes_delivered_history_without_sorting() {
    let _clock = crate::InjectedClock::set(1_000_000);
    let store = resolved_store();
    store.with_conn(|c| c.execute(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<5000)
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,delivered_at)
         SELECT 'history-'||x,'user','session-a','Which option?',1,2,3 FROM n", [],
    )).unwrap();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {RESOLVED_USER_DELIVERY_SQL}"))?
                .query_map(params![2, 1_000_000], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(plan.contains("ask_resolved_user_delivery_idx"), "{plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            let mut statement = c.prepare(RESOLVED_USER_DELIVERY_SQL)?;
            let ids = statement
                .query_map(params![2, 1_000_000], |r| r.get::<_, String>("request_id"))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(ids, ["dismissed", "answer-a"]);
            assert!(statement.get_status(rusqlite::StatementStatus::VmStep) < 300);
            Ok(())
        })
        .unwrap();
}
