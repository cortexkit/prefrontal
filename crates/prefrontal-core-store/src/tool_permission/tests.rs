use super::*;
use crate::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, CoreNoticeOutcome,
    InboxClaim, InboxTarget, ReceiptOutcome, RenderedMember,
};
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::StatementStatus;

fn store() -> (ScratchDir, AlfonsoCoreStore) {
    let directory = ScratchDir::new("tool-permission-wait-index");
    let descriptor = dev_descriptor(
        "tool-permission-wait-index",
        directory.join("store.db").to_string_lossy().into_owned(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    (directory, store)
}

#[test]
fn pending_card_settlements_recover_and_deliver_only_their_own_round() {
    let (_directory, store) = store();
    let bodies = [
        r#"{"elicitation_id":"el_pending","purpose":"settled","fields":{"outcome":"answered"}}"#,
        r#"{"elicitation_id":"el_pending","purpose":"settled","round":1,"fields":{"outcome":"answered"}}"#,
    ];
    store.with_conn(|conn| {
        for (round, body) in bodies.iter().enumerate() {
            conn.execute("INSERT INTO tool_permission_notice(elicitation_id,purpose,round,body_json,delivered,created_at) VALUES('el_pending','settled',?1,?2,0,?1)",params![round as u32,body])?;
        }
        Ok(())
    }).unwrap();
    assert_eq!(store.pending_tool_permission_notices().unwrap().len(), 2);
    assert!(store
        .inbox_record_permission_result("el_pending", "settled", bodies[0], 10)
        .unwrap()
        .is_none());
    assert_eq!(
        store.pending_tool_permission_notices().unwrap(),
        vec![("el_pending".into(), bodies[1].into())]
    );
    assert!(store
        .inbox_record_permission_result("el_pending", "settled", bodies[1], 11)
        .unwrap()
        .is_none());
    assert!(store.pending_tool_permission_notices().unwrap().is_empty());
}

#[test]
fn a_repeated_opening_notice_only_moves_the_cards_end_later() {
    let (_directory, store) = store();
    let record = |round: u32, end: i64| {
        let body = serde_json::json!({"elicitation_id":"el_again","purpose":"escalated",
            "round":round,"fields":{"subject":"Turn on","expires_at_ms":end}})
        .to_string();
        store
            .record_tool_permission_notice("el_again", "escalated", &body, None, None, &[], 10)
            .unwrap()
    };
    let end = |round: u32| -> i64 {
        store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT json_extract(body_json,'$.fields.expires_at_ms')
                     FROM tool_permission_notice WHERE elicitation_id='el_again' AND round=?1",
                    [round],
                    |row| row.get(0),
                )
            })
            .unwrap()
    };
    assert!(matches!(
        record(1, 500),
        ToolPermissionNoticeReceipt::Recorded
    ));
    for (repeated, kept) in [(900, 900), (700, 900)] {
        assert!(matches!(
            record(1, repeated),
            ToolPermissionNoticeReceipt::AlreadyRecorded
        ));
        assert_eq!(end(1), kept);
    }
    // A new round is a card of its own, with its own end.
    assert!(matches!(
        record(2, 600),
        ToolPermissionNoticeReceipt::Recorded
    ));
    assert_eq!((end(1), end(2)), (900, 600));
}

const WORKER_SCOPE: &str = "44444444444444444444444444444444";

fn running_worker(store: &AlfonsoCoreStore) {
    store
        .register_inbox_test_head("head", "opencode", "head-session")
        .unwrap();
    store.with_conn(|conn| {
        conn.execute(
            "INSERT INTO manager_task(background_task_id,parent_session_id,session_id,substrate,task_state,status_snapshot,recovery_state,started_at,time_created,time_updated)
             VALUES('permission-worker','head-session','worker-session','broca','running','running','active',1,1,1)",
            [],
        )?;
        conn.execute(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
             VALUES(?1,'worker',1,'broca','permission-worker','worker-session',1,1)",
            [WORKER_SCOPE],
        )?;
        Ok(())
    }).unwrap();
}

#[test]
fn permission_result_recovery_unpins_a_retired_worker_item() {
    let (_directory, store) = store();
    running_worker(&store);
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    let id = "acc_ended";
    let body = serde_json::json!({
        "elicitation_id": id,
        "purpose": "settled",
        "asker": {"scope_ref": WORKER_SCOPE, "scope_epoch": 1},
        "fields": {"outcome": "allow_once", "answered_by": "head"}
    })
    .to_string();
    assert_eq!(
        store
            .record_tool_permission_notice(
                id,
                "settled",
                &body,
                None,
                None,
                &[(WORKER_SCOPE, 1)],
                2
            )
            .unwrap(),
        ToolPermissionNoticeReceipt::Recorded
    );
    let item_id: String = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT item_id FROM inbox_item WHERE family='parent_answer_to_worker' AND state='pending'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed',finalized_at=3
                 WHERE background_task_id='permission-worker'",
                [],
            )?;
            conn.execute("UPDATE session_scope SET removed_at=3 WHERE scope_ref=?1", [WORKER_SCOPE])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.inbox_sweep_stranded(4).unwrap().target_terminal, 1);
    assert_eq!(
        store.pending_tool_permission_notices().unwrap(),
        vec![(id.into(), body.clone())]
    );
    let after_retention = 31 * 24 * 60 * 60 * 1_000_i64;
    assert_eq!(
        store.prune_inbox_finished_items(after_retention).unwrap(),
        0
    );

    assert!(store
        .inbox_record_permission_result(id, "settled", &body, 5)
        .unwrap()
        .is_none());
    let pending = store.pending_tool_permission_notices().unwrap();
    assert!(
        pending.is_empty(),
        "the result can never reach the ended worker, yet it is still pending: {pending:?}"
    );
    assert_eq!(
        store.prune_inbox_finished_items(after_retention).unwrap(),
        1
    );
    assert!(store.inbox_get(&item_id).unwrap().is_none());
}

#[test]
fn permission_result_for_an_ended_worker_scope_leaves_the_recovery_page() {
    let (_directory, store) = store();
    let scope = "55555555555555555555555555555555";
    let body = serde_json::json!({
        "elicitation_id": "acc_ended",
        "purpose": "settled",
        "asker": {"scope_ref": scope, "scope_epoch": 1},
        "fields": {"answered_by": "user", "outcome": "answered"}
    })
    .to_string();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated,finalized_at)
                 VALUES('bg_ended','completed','completed',1,2,2)",
                [],
            )?;
            conn.execute(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,removed_at,created_at,updated_at)
                 VALUES(?1,'worker',1,'broca','bg_ended','broca:worker-session',2,1,2)",
                [scope],
            )?;
            conn.execute(
                "INSERT INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at)
                 VALUES('acc_ended','settled',?1,0,1)",
                [&body],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(store
        .inbox_record_permission_result("acc_ended", "settled", &body, 10)
        .unwrap()
        .is_none());
    assert!(
        store.pending_tool_permission_notices().unwrap().is_empty(),
        "the result can never reach the ended worker, yet it is still pending: {:?}",
        store.pending_tool_permission_notices().unwrap()
    );
}

#[test]
fn permission_result_recovery_drains_the_old_epoch_without_touching_the_live_round() {
    let (_directory, store) = store();
    running_worker(&store);
    let id = "acc_moved";
    let settlement = |round, epoch| {
        serde_json::json!({
            "elicitation_id": id,
            "purpose": "settled",
            "round": round,
            "asker": {"scope_ref": WORKER_SCOPE, "scope_epoch": epoch},
            "fields": {"outcome": "allow_once", "answered_by": "head"}
        })
        .to_string()
    };
    let stale = settlement(1, 1);
    let live = settlement(2, 2);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO tool_permission_notice(elicitation_id,purpose,round,body_json,delivered,created_at)
                 VALUES(?1,'settled',1,?2,0,2)",
                params![id, stale],
            )?;
            conn.execute(
                "UPDATE session_scope SET scope_epoch=2 WHERE scope_ref=?1",
                [WORKER_SCOPE],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .record_tool_permission_notice(
                id,
                "settled",
                &live,
                None,
                None,
                &[(WORKER_SCOPE, 2)],
                3
            )
            .unwrap(),
        ToolPermissionNoticeReceipt::Recorded
    );
    assert_eq!(
        store.pending_tool_permission_notices().unwrap(),
        vec![(id.into(), stale.clone()), (id.into(), live.clone())]
    );

    assert!(store
        .inbox_record_permission_result(id, "settled", &stale, 4)
        .unwrap()
        .is_none());
    assert_eq!(
        store.pending_tool_permission_notices().unwrap(),
        vec![(id.into(), live.clone())]
    );

    let outcome = store
        .inbox_record_permission_result(id, "settled", &live, 5)
        .unwrap();
    let Some(CoreNoticeOutcome::Inserted {
        item_id, target, ..
    }) = outcome
    else {
        panic!("the live worker's permission result was not queued: {outcome:?}");
    };
    assert_eq!(target, InboxTarget::Worker("permission-worker".into()));
    let item = store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.state, ItemState::Pending);
    assert_eq!(
        item.source["permission_body"],
        serde_json::from_str::<serde_json::Value>(&live).unwrap()
    );

    let reply = store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 2,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: false,
                capabilities: serde_json::json!({"steer": true}),
            },
            ride_only_ids: vec![],
            now_ms: 6,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = reply else {
        panic!("the live worker could not take its permission result: {reply:?}");
    };
    let attempt_id = claim.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id: item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                }],
                bytes: b"answer".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: serde_json::json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 7,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(&attempt_id, 7).unwrap());
    store
        .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, 8)
        .unwrap();
    assert_eq!(
        store.inbox_get(&item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert!(store.pending_tool_permission_notices().unwrap().is_empty());
}

#[test]
fn ended_seat_permission_repair_is_bounded_resumes_and_handles_notice_only_asks() {
    let (directory, mut store) = store();
    store.with_conn(|conn| {
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,attempt_session,bound_session,removed_at,created_at,updated_at)
            VALUES('44444444444444444444444444444444','worker',1,'broca','old-session','old-session',2,1,2)",[])?;
        for n in 0..65 {
            let id=if n==0 { "acc_1416".to_owned() } else { format!("acc_old_{n:04}") };
            let body=serde_json::json!({"elicitation_id":id,"purpose":"head_ask","asker":{"scope_ref":"44444444444444444444444444444444","scope_epoch":1}}).to_string();
            conn.execute("INSERT INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at) VALUES(?1,'head_ask',?2,1,1)",params![id,body])?;
        }
        conn.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,next_reconcile_at,host_queued_at)
            VALUES('old-seat-stall-nudge','renudge_parent','head-session','prov',1,
            '{\"ask_reminder\":{\"asks\":[{\"ask_id\":\"acc_1416\"}]} }','not_sent',1,3,2)",[])?;
        Ok(())
    }).unwrap();
    assert_eq!(store.retire_ended_seat_tool_permissions(10).unwrap(), 64);
    assert!(store
        .tool_permission_notice("acc_1416", "withdrawn")
        .unwrap()
        .is_some());
    let descriptor = dev_descriptor(
        "tool-permission-wait-index",
        directory.join("store.db").to_string_lossy().into_owned(),
    );
    drop(store);
    store = open_migrated_for_tests(&descriptor).unwrap();
    assert_eq!(store.retire_ended_seat_tool_permissions(11).unwrap(), 1);
    assert_eq!(store.retire_ended_seat_tool_permissions(12).unwrap(), 0);
    store.with_conn(|conn| {
        let closed:i64=conn.query_row("SELECT count(*) FROM tool_permission_notice WHERE purpose='withdrawn'",[],|r|r.get(0))?;
        assert_eq!(closed,65);
        let nudge:(String,Option<i64>,Option<i64>)=conn.query_row("SELECT status,next_reconcile_at,host_queued_at FROM effect_intent WHERE effect_id='old-seat-stall-nudge'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        assert_eq!(nudge,("superseded".into(),None,None));
        Ok(())
    }).unwrap();
}

#[test]
fn ended_seat_permission_empty_probe_avoids_history_scans() {
    let (_directory, store) = store();
    store.with_conn(|conn| {
        conn.execute_batch("WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<12000)
            INSERT INTO module_config(key,value_json,updated_at) SELECT 'history/'||n,'{}',1 FROM history;")?;
        let plan=conn.prepare(&format!("EXPLAIN QUERY PLAN {ENDED_SEAT_PERMISSIONS_SQL}"))?.query_map([SEAT_OPEN],|r|r.get::<_,String>(3))?.collect::<Result<Vec<_>,_>>()?;
        let mut stmt=conn.prepare(ENDED_SEAT_PERMISSIONS_SQL)?;
        assert!(stmt.query([SEAT_OPEN])?.next()?.is_none());
        assert_eq!(stmt.get_status(StatementStatus::FullscanStep),0,"{plan:?}");
        let steps=stmt.get_status(StatementStatus::VmStep);
        assert!(steps<100,"{steps} VM steps: {plan:?}");
        eprintln!("empty seat cleanup probe: {steps} VM steps, 0 fullscan steps; {plan:?}");
        Ok(())
    }).unwrap();
    assert_eq!(store.retire_ended_seat_tool_permissions(1).unwrap(), 0);
    assert_eq!(store.retire_ended_seat_tool_permissions(2).unwrap(), 0);
}

#[test]
fn taskless_worker_tool_permission_notice_parks_only_a_bound_live_epoch() {
    let (_directory, store) = store();
    let scope_ref = "44444444444444444444444444444444";
    store.with_conn(|conn| {
        conn.execute(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,attempt_session,bound_session,created_at,updated_at)
             VALUES(?1,'worker',1,'broca','consult-seat','consult-seat',1,1)",
            [scope_ref],
        )?;
        Ok(())
    }).unwrap();
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID":"acc_seat", "recipientKind":"parent_session",
        "askerSessionID":"consult-seat", "parentSessionID":"head-session",
        "question":"May the seat read?", "blocking":true, "askedAt":1
    }))
    .unwrap();
    assert_eq!(
        store
            .record_tool_permission_notice(
                "acc_seat",
                "head_ask",
                "{}",
                Some(&input),
                None,
                &[(scope_ref, 1)],
                1
            )
            .unwrap(),
        ToolPermissionNoticeReceipt::Recorded
    );
    let ask = store.with_conn(|conn| conn.query_row(
        "SELECT asker_session_id,task_id,blocking FROM ask_requests WHERE request_id='acc_seat'",
        [], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?)),
    )).unwrap();
    assert_eq!(ask, ("consult-seat".into(), None, true));
    for (id, epoch, update) in [
        ("acc_stale", 2, "SELECT 1"),
        (
            "acc_unbound",
            1,
            "UPDATE session_scope SET bound_session=NULL",
        ),
        (
            "acc_removed",
            1,
            "UPDATE session_scope SET bound_session='consult-seat',removed_at=2",
        ),
    ] {
        store.with_conn(|conn| conn.execute_batch(update)).unwrap();
        assert_eq!(
            store
                .record_tool_permission_notice(
                    id,
                    "head_ask",
                    "{}",
                    None,
                    None,
                    &[(scope_ref, epoch)],
                    2
                )
                .unwrap(),
            ToolPermissionNoticeReceipt::SessionNotLive,
            "{id}"
        );
        assert!(store
            .tool_permission_notice(id, "head_ask")
            .unwrap()
            .is_none());
    }
    assert_eq!(
        store
            .attempt_session_for_scope_ref(scope_ref)
            .unwrap()
            .as_deref(),
        Some("consult-seat")
    );
    assert_eq!(
        store.attempt_session_for_scope_ref("never-held").unwrap(),
        None
    );
}

#[test]
fn new_run_permission_wait_lookup_seeks_live_task_index_without_history_scan() {
    let (_directory, store) = store();
    store.with_conn(|conn| {
        conn.execute_batch(
            "WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<12000)
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
               question,asked_at,answered_at,purpose,blocking)
             SELECT 'history-'||n,'parent_session','worker','task-'||n,
               printf('%03000d',n),1,2,'tool_permission',1 FROM history;
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
               question,asked_at,purpose,blocking)
             VALUES('live-other','parent_session','worker','other','permission?',1,'tool_permission',1);"
        )?;
        for sql in [
            TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL,
            RELEASE_TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL,
        ] {
            let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(params!["absent", "new-run"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|line| line.contains("SEARCH ask_requests USING INDEX ask_requests_tool_permission_wait_idx (task_id=?)")), "{plan:?}");
            let mut statement = conn.prepare(sql)?;
            assert!(statement.query(params!["absent", "new-run"])?.next()?.is_none());
            assert_eq!(statement.get_status(StatementStatus::FullscanStep), 0, "{plan:?}");
            let steps = statement.get_status(StatementStatus::VmStep);
            assert!(steps < 100, "empty task lookup used {steps} VM steps: {plan:?}");
        }
        Ok(())
    }).unwrap();
    assert!(!store
        .release_tool_permission_waits_for_new_run("absent", "new-run")
        .unwrap());
}

#[test]
fn new_run_permission_wait_index_preserves_release_predicates() {
    let (_directory, store) = store();
    store.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,progress_json)
             VALUES('task','running',1,1,'{\"toolPermissionWaitRuns\":{\"old\":\"old-run\",\"same\":\"new-run\",\"nontext\":1,\"answered\":\"old-run\",\"canceled\":\"old-run\",\"prose\":\"old-run\"}}');
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,
               question,asked_at,purpose,blocking,answered_at,canceled_at) VALUES
             ('old','parent_session','worker','task','permission?',1,'tool_permission',1,NULL,NULL),
             ('same','parent_session','worker','task','permission?',1,'tool_permission',1,NULL,NULL),
             ('nontext','parent_session','worker','task','permission?',1,'tool_permission',1,NULL,NULL),
             ('unmapped','parent_session','worker','task','permission?',1,'tool_permission',1,NULL,NULL),
             ('answered','parent_session','worker','task','permission?',1,'tool_permission',1,2,NULL),
             ('canceled','parent_session','worker','task','permission?',1,'tool_permission',1,NULL,2),
             ('prose','parent_session','worker','task','prose?',1,'general',1,NULL,NULL),
             ('other','parent_session','worker','other-task','permission?',1,'tool_permission',1,NULL,NULL);"
        )?;
        Ok(())
    }).unwrap();
    let writes = store.writer_access_call_count();
    assert!(store
        .release_tool_permission_waits_for_new_run("task", "new-run")
        .unwrap());
    assert_eq!(store.writer_access_call_count() - writes, 1);
    assert!(!store
        .release_tool_permission_waits_for_new_run("task", "new-run")
        .unwrap());
    assert_eq!(
        store.writer_access_call_count() - writes,
        1,
        "a poll with nothing to release must not take the writer"
    );
    store
        .with_conn(|conn| {
            let blocking = conn
                .prepare(
                    "SELECT request_id FROM ask_requests WHERE blocking=1 ORDER BY request_id",
                )?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                blocking,
                ["answered", "canceled", "nontext", "other", "prose", "same", "unmapped"]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_new_round_forgets_the_earlier_decision_and_refuses_it_when_it_comes_late() {
    let (_directory, store) = store();
    let id = "el_rounds";
    let open = |purpose: &str, round: u32| {
        let body = format!(r#"{{"elicitation_id":"{id}","purpose":"{purpose}","round":{round}}}"#);
        store
            .record_tool_permission_notice(id, purpose, &body, None, None, &[], 1)
            .unwrap();
    };
    let decide = |round: u32, deliver: &str| {
        let round = crate::presence_delivery::AskPresenceTarget::CardRound(round);
        store
            .record_presence_delivery("card", id, "", deliver, 2, Some(&round))
            .unwrap();
    };
    let decided = || {
        store
            .presence_deliveries("card", &[id.to_owned()])
            .unwrap()
            .pop()
            .map(|row| row.deliver)
    };
    open("escalated", 0);
    decide(0, "desktop");
    assert_eq!(decided().as_deref(), Some("desktop"));

    open("escalated", 1);
    assert_eq!(decided(), None, "round one opened");
    decide(0, "desktop");
    assert_eq!(decided(), None, "a late decision of round zero");
    decide(1, "phone");
    // Neither a late notice of round zero nor a second one of round one is a new round.
    open("user_ask", 0);
    open("user_ask", 1);
    assert_eq!(decided().as_deref(), Some("phone"));
}

#[test]
fn undecided_cards_are_found_within_their_window_by_the_notice_index() {
    let (_directory, store) = store();
    let steps = store
        .with_read(|conn| {
            conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {OPEN_CARDS_WITHOUT_A_DECISION_SQL}"
            ))?
            .query_map([0, 1, 0, 0, 64], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    println!("{}", steps.join("\n"));
    assert!(
        steps[0].contains("INDEX tool_permission_notice_pending")
            && steps[0].contains("(delivered=? AND created_at>? AND created_at<?)"),
        "{steps:?}"
    );
    assert!(
        steps
            .iter()
            .all(|step| !step.contains("SCAN") && !step.contains("TEMP B-TREE")),
        "{steps:?}"
    );
}
