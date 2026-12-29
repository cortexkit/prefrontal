#[test]
fn work_prompt_successor_lookup_seeks_both_lineages_and_keeps_order() {
    let db = TestDb::new("work-prompt-successors");
    let store = db.open();
    for (id, at, legacy, current, phase) in [
        ("ct_old_terminal", 1, true, true, "done"),
        ("ct_a_current", 10, false, true, "fanout"),
        ("ct_b_legacy", 10, true, false, "fanout"),
        ("ct_c_both", 20, true, true, "fanout"),
        ("ct_other", 0, false, false, "fanout"),
    ] {
        let record = input(id);
        store.seed_spec_campaign(&record, at).unwrap();
        store
            .with_conn(|c| {
                // Model historical simultaneous successors without asking current
                // fire admission to create another live successor for the source.
                if legacy {
                    c.execute("UPDATE consult SET prompt_json=?2 WHERE consult_id=?1",
                        params![id, r#"{"refiredFrom":"source"}"#])?;
                }
                c.execute(
                    "UPDATE consult SET phase=?2 WHERE consult_id=?1",
                    params![id, phase],
                )?;
                if current {
                    c.execute(
                        "UPDATE campaign SET refired_from='source' WHERE campaign_id=?1",
                        [id],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }
    store
        .with_conn(|c| c.execute("DELETE FROM campaign WHERE campaign_id='ct_b_legacy'", []))
        .unwrap();
    store
        .with_read(|c| {
            assert_eq!(
                live_spec_refire_successor_conn(c, "source", None)?.as_deref(),
                Some("ct_a_current")
            );
            assert_eq!(
                live_spec_refire_successor_conn(c, "source", Some("ct_a_current"))?.as_deref(),
                Some("ct_b_legacy")
            );
            assert_eq!(live_spec_refire_successor_conn(c, "absent", None)?, None);
            let plan = c
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {LIVE_SPEC_REFIRE_SUCCESSOR_SQL}"
                ))?
                .query_map(params!["source", Option::<String>::None], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for index in ["idx_campaign_refired_from", "consult_live_refired_from_idx"] {
                assert!(
                    plan.iter()
                        .any(|line| line.contains("SEARCH") && line.contains(index)),
                    "missing indexed lineage seek {index}: {plan:?}"
                );
            }
            assert!(
                !plan
                    .iter()
                    .any(|line| line.starts_with("SCAN q") || line.starts_with("SCAN c")),
                "lineage lookup must not scan history: {plan:?}"
            );
            Ok(())
        })
        .unwrap();
    // A malformed legacy payload must not hide a valid campaign-table lineage.
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE consult SET prompt_json='not JSON' WHERE consult_id='ct_a_current'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        store
            .live_spec_refire_successor("source")
            .unwrap()
            .as_deref(),
        Some("ct_a_current")
    );
    store.with_conn(|c| c.execute("UPDATE consult SET phase='done' WHERE consult_id IN ('ct_a_current','ct_b_legacy')", [])).unwrap();
    assert_eq!(
        store
            .live_spec_refire_successor("source")
            .unwrap()
            .as_deref(),
        Some("ct_c_both")
    );
}

#[test]
fn work_prompt_reads_do_not_wait_for_the_writer() {
    let db = TestDb::new("work-prompt-readers");
    let store = std::sync::Arc::new(db.open());
    let held = store.write_ledger_gate.lock().unwrap();
    std::thread::scope(|scope| {
        let (send, receive) = std::sync::mpsc::channel();
        let reader = std::sync::Arc::clone(&store);
        scope.spawn(move || {
            assert_eq!(reader.live_spec_refire_successor("missing").unwrap(), None);
            send.send("successor").unwrap();
            assert!(!reader.slice_has_live_worker("missing").unwrap());
            send.send("slice").unwrap();
            assert!(reader.get_task_pause("missing").unwrap().is_none());
            send.send("pause").unwrap();
            send.send("binding").unwrap();
            reader.agent_placement_snapshot().unwrap();
            send.send("placement").unwrap();
            assert!(matches!(
                reader
                    .ask_answer_authority("missing", Some("head"), false)
                    .unwrap(),
                crate::ask::AskAnswerAuthority::NotFound
            ));
            send.send("authority").unwrap();
            assert!(reader.get_ask_form("missing").unwrap().is_none());
            send.send("form").unwrap();
            assert!(!reader.task_has_ended_held_worker_ask("missing").unwrap());
            send.send("ended-ask").unwrap();
            assert!(reader.ask_reminder_state("missing").unwrap().is_none());
            send.send("reminder").unwrap();
            assert!(reader.work_policy_refusals("missing").unwrap().is_empty());
            send.send("refusals").unwrap();
        });
        let result = [
            "successor",
            "slice",
            "pause",
            "binding",
            "placement",
            "authority",
            "form",
            "ended-ask",
            "reminder",
            "refusals",
        ]
        .into_iter()
        .try_for_each(|expected| {
            receive
                .recv_timeout(std::time::Duration::from_secs(2))
                .map(|actual| assert_eq!(actual, expected))
        });
        drop(held);
        result.expect("work prompt's read-only preflight must not acquire the writer");
    });
}

#[test]
fn work_prompt_history_and_receipt_reads_never_touch_writer() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let db = TestDb::new("work-prompt-history-readers");
    let store = db.open();
    store.with_conn_mut(|conn| {
        conn.execute_batch("INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
            VALUES ('bg_history','running','running',1,1);
            INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at)
            VALUES ('old','parent_session','bg_history','bg_history','head','old question',10),
                   ('latest','parent_session','bg_history','bg_history','head','latest question',20);
            INSERT INTO held_worker_ask(carrier,call_key,request_id,task_id,owner,scope_ref,scope_epoch,metadata_json,state)
            VALUES ('reserved:broca','old-call','old','bg_history','owner','scope',1,'{}','withdrawn');")?;
        conn.flush_prepared_statement_cache();
        conn.authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "ask_requests" | "held_worker_ask" | "work_item_policy_refusal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }))?;
        Ok(())
    }).unwrap();
    let before = store.writer_access_call_count();
    // The newest question is not held; an older withdrawn call cannot block it.
    assert_eq!(store.latest_ended_held_worker_question("bg_history").unwrap(), None);
    assert_eq!(
        store
            .ask_reminder_state("latest")
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    assert!(store.work_policy_refusals("missing").unwrap().is_empty());
    assert_eq!(store.writer_access_call_count(), before);
    store.with_conn_mut(|conn| {
        conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
        conn.execute_batch("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at)
            VALUES ('tied','parent_session','bg_history','bg_history','head','same timestamp, newer row',20);
            INSERT INTO held_worker_ask(carrier,call_key,request_id,task_id,owner,scope_ref,scope_epoch,metadata_json,state)
            VALUES ('reserved:broca','tied-call','tied','bg_history','owner','scope',1,'{}','withdrawn');")
    }).unwrap();
    assert_eq!(store.latest_ended_held_worker_question("bg_history").unwrap(), Some(("tied".into(), "same timestamp, newer row".into())));
    store.with_read(|conn| {
        let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {}", crate::held_worker_ask::ENDED_HELD_ASK_SQL))?
            .query_map(["bg_history"], |row| row.get::<_,String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|line| line.contains("SEARCH a USING INDEX ask_requests_task_history_idx")), "history must seek the task: {plan:?}");
        assert!(!plan.iter().any(|line| line.starts_with("SCAN a")), "history must not scan all asks: {plan:?}");
        Ok(())
    }).unwrap();
}
