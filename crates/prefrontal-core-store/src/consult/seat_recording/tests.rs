use std::sync::Barrier;

use super::*;
use super::{SeatRecordInput::*, SeatRecordRefusal::*, SeatRecordTool::*};

fn store() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("seat-recording");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "seat-recording",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn seed_attempt(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
    kind: &str,
    phase: &str,
    state: &str,
    stamp: Option<SeatRecordTool>,
) {
    let context = stamp.map(|tool| serde_json::json!({"seat_recording": tool.tool_name()}));
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO consult
                  (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,
                   phase,created_at,updated_at,caller_origin_dir,caller_project_id,
                   caller_project_id_provisional,caller_project_id_provisional_since)
                 VALUES (?1,?1,'test','/fixture','{}','{}','fanout',1,1,'/fixture','project',0,NULL)
                 ON CONFLICT(consult_id) DO NOTHING",
                [kind],
            )?;
            conn.execute(
                "INSERT INTO llm_attempt
                  (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                   payload_digest,session_id,send_id,state,next_action_at,created_at,
                   registry_context_json)
                 VALUES (?1,?2,?2,?3,0,?1,1,0,'digest',?4,?1,?5,1,1,?6)",
                params![
                    attempt_id,
                    kind,
                    phase,
                    format!("session-{attempt_id}"),
                    state,
                    context.map(|json| json.to_string()),
                ],
            )?;
            Ok(())
        })
        .unwrap();
}

fn record(item_id: &str, body_json: &str) -> SeatRecordInput {
    Record {
        item_id: item_id.into(),
        body_json: body_json.into(),
    }
}

fn withdraw(item_id: &str, reason: &str) -> SeatRecordInput {
    Withdraw {
        item_id: item_id.into(),
        reason: reason.into(),
    }
}

#[test]
fn records_replaces_withdraws_and_revives_in_sequence() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "verdict", "fanout", "canceling", Some(Claim));
    seed_attempt(&store, "b", "spec", "fanout", "sent", Some(Finding));
    let write = |now, input| {
        store
            .record_seat_item_by_session("session-a", Claim, now, || Ok(input))
            .unwrap()
            .unwrap()
    };
    assert_eq!(
        write(2, record("z", r#"{"id":"z","claim":"first"}"#)),
        SeatRecordAck {
            item_id: "z".into(),
            live_count: 1,
        }
    );
    assert_eq!(write(3, record("a", r#"{"id":"a"}"#)).live_count, 2);
    let updated = r#"{"id":"z","claim":"corrected"}"#;
    assert_eq!(write(4, record("z", updated)).live_count, 2);
    assert_eq!(write(5, withdraw("z", "superseded")).live_count, 1);
    assert_eq!(write(6, withdraw("z", "retracted")).live_count, 1);
    let rows = store.list_seat_record_items("a").unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.seq, r.item_id.as_str()))
            .collect::<Vec<_>>(),
        vec![(1, "z"), (2, "a")]
    );
    assert_eq!(
        rows[0],
        SeatRecordItem {
            consult_id: "verdict".into(),
            attempt_id: "a".into(),
            item_id: "z".into(),
            seq: 1,
            kind: Claim,
            body_json: updated.into(),
            withdrawn: true,
            reason: Some("retracted".into()),
            recorded_at: 2,
            updated_at: 6,
        }
    );
    let revived = r#"{"id":"z","claim":"restored"}"#;
    assert_eq!(write(7, record("z", revived)).live_count, 2);
    let row = &store.list_seat_record_items("a").unwrap()[0];
    assert_eq!(row.body_json, revived);
    assert_eq!((row.seq, row.recorded_at, row.updated_at), (1, 2, 7));
    assert!(!row.withdrawn);
    assert_eq!(row.reason, None);

    let finding = r#"{"id":"z","detail":"independent finding"}"#;
    let ack = store
        .record_seat_item_by_session("session-b", Finding, 8, || Ok(record("z", finding)))
        .unwrap()
        .unwrap();
    assert_eq!(ack.live_count, 1);
    let row = &store.list_seat_record_items("b").unwrap()[0];
    assert_eq!((row.kind, row.body_json.as_str()), (Finding, finding));
    assert_eq!(
        store.list_seat_record_items("a").unwrap()[0].body_json,
        revived
    );
}

#[test]
fn checks_caller_stamp_tool_and_state_before_decoding() {
    let (_dir, store) = store();
    seed_attempt(&store, "merge", "spec", "merge", "replied", Some(Finding));
    seed_attempt(&store, "text", "verdict", "fanout", "replied", None);
    seed_attempt(
        &store,
        "settled",
        "verdict",
        "fanout",
        "replied",
        Some(Claim),
    );
    seed_attempt(&store, "admitted", "spec", "fanout", "sent", Some(Finding));

    for (session, tool, expected) in [
        ("unknown", Claim, NotCallerAttempt),
        ("session-merge", Claim, NotCallerAttempt),
        ("session-text", Finding, RecordingNotOffered),
        ("session-settled", Finding, WrongToolForSeat),
        ("session-settled", Claim, AttemptSettled),
    ] {
        let refusal = store
            .record_seat_item_by_session(session, tool, 2, || {
                panic!("a refused call must not decode its payload")
            })
            .unwrap();
        assert_eq!(refusal, Err(expected), "{session}");
    }
    for expected in [
        IdMissing,
        ItemInvalid {
            field: "detail".into(),
        },
        ReasonMissing,
        ReasonWithoutWithdraw,
    ] {
        assert_eq!(
            store
                .record_seat_item_by_session("session-admitted", Finding, 2, || {
                    Err(expected.clone())
                })
                .unwrap(),
            Err(expected)
        );
    }
    for attempt in ["merge", "text", "settled", "admitted"] {
        assert!(store.list_seat_record_items(attempt).unwrap().is_empty());
    }
}

#[test]
fn prepared_seat_can_retry_recording_after_send_is_confirmed() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "verdict", "fanout", "prepared", Some(Claim));
    let write = || {
        store
            .record_seat_item_by_session("session-a", Claim, 2, || {
                Ok(record("item", r#"{"id":"item"}"#))
            })
            .unwrap()
    };
    assert_eq!(write().unwrap_err().code(), "send_not_confirmed");
    assert!(store.list_seat_record_items("a").unwrap().is_empty());

    for (state, expected) in [("sent", Ok(1)), ("replied", Err("attempt_settled"))] {
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE llm_attempt SET state=?1 WHERE attempt_id='a'",
                    [state],
                )
            })
            .unwrap();
        assert_eq!(
            write().map(|ack| ack.live_count).map_err(|r| r.code()),
            expected
        );
    }
}

#[test]
fn enforces_byte_bounds_and_checks_unknown_id_first() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "spec", "fanout", "sent", Some(Finding));
    let write = |input| {
        store
            .record_seat_item_by_session("session-a", Finding, 2, || Ok(input))
            .unwrap()
    };
    let body = format!(r#"{{"id":"a","detail":"{}"}}"#, "é".repeat(4085));
    assert_eq!(body.len(), 8192);
    assert!(write(record("a", &body)).is_ok());
    let too_large = format!(r#"{{"id":"a","detail":"{}x"}}"#, "é".repeat(4085));
    assert_eq!(too_large.len(), 8193);
    assert_eq!(write(record("a", &too_large)), Err(ItemTooLarge));

    let reason = "é".repeat(512);
    let long_reason = format!("{reason}x");
    assert_eq!(write(withdraw("A", &long_reason)), Err(IdUnknown));
    assert_eq!(write(withdraw("a", &long_reason)), Err(ReasonTooLarge));
    assert!(write(withdraw("a", &reason)).is_ok());
    let rows = store.list_seat_record_items("a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].reason.as_deref(), Some(reason.as_str()));
    assert_eq!(rows[0].body_json, body);
}

#[test]
fn two_new_ids_at_63_allow_exactly_one_and_keep_existing_ids_writable() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "verdict", "fanout", "sent", Some(Claim));
    let write = |input| {
        store
            .record_seat_item_by_session("session-a", Claim, 2, || Ok(input))
            .unwrap()
    };
    for i in 0..63 {
        let id = i.to_string();
        assert!(write(record(&id, &format!(r#"{{"id":"{id}"}}"#))).is_ok());
    }
    assert_eq!(write(withdraw("0", "not current")).unwrap().live_count, 62);

    let barrier = Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            barrier.wait();
            write(record("a", r#"{"id":"a"}"#))
        });
        let b = scope.spawn(|| {
            barrier.wait();
            write(record("b", r#"{"id":"b"}"#))
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    let (winner, loser, ack) = match (a, b) {
        (Ok(ack), Err(IdCapReached)) => ("a", "b", ack),
        (Err(IdCapReached), Ok(ack)) => ("b", "a", ack),
        outcomes => panic!("expected one success and one cap refusal: {outcomes:?}"),
    };
    assert_eq!(ack.item_id, winner);
    assert_eq!(ack.live_count, 63);
    let rows = store.list_seat_record_items("a").unwrap();
    assert_eq!(rows.len(), 64);
    assert_eq!(rows[63].item_id, winner);
    assert!(!rows.iter().any(|row| row.item_id == loser));
    assert_eq!(write(record("0", r#"{"id":"0"}"#)).unwrap().live_count, 64);
    assert_eq!(write(withdraw("1", "retracted")).unwrap().live_count, 63);
    assert_eq!(
        write(record("2", r#"{"id":"2","claim":"updated"}"#))
            .unwrap()
            .live_count,
        63
    );
}

#[test]
fn closing_is_idempotent_and_freezes_the_record() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "verdict", "fanout", "sent", Some(Claim));
    store
        .record_seat_item_by_session("session-a", Claim, 2, || Ok(record("a", r#"{"id":"a"}"#)))
        .unwrap()
        .unwrap();
    let before = store.list_seat_record_items("a").unwrap();
    store.close_seat_record("a", 3).unwrap();
    store.close_seat_record("a", 4).unwrap();
    assert_eq!(
        store
            .with_read(|conn| conn.query_row(
                "SELECT count(*),min(closed_at) FROM seat_record_close WHERE attempt_id='a'",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            ))
            .unwrap(),
        (1, 3)
    );
    assert_eq!(
        store
            .record_seat_item_by_session("session-a", Claim, 5, || {
                panic!("a closed attempt must not decode its payload")
            })
            .unwrap(),
        Err(AttemptSettled)
    );
    assert_eq!(store.list_seat_record_items("a").unwrap(), before);
}

#[test]
fn fresh_store_consult_deletion_removes_verdict_and_recording_rows() {
    let dir = crate::ScratchDir::new("seat-recording-fresh");
    let store = AlfonsoCoreStore::open_cut_release(&crate::dev_descriptor(
        "seat-recording-fresh",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    seed_attempt(&store, "a", "verdict", "fanout", "sent", Some(Claim));
    seed_attempt(&store, "b", "spec", "fanout", "sent", Some(Finding));
    for (attempt, tool) in [("a", Claim), ("b", Finding)] {
        store
            .record_seat_item_by_session(&format!("session-{attempt}"), tool, 2, || {
                Ok(record("x", r#"{"id":"x"}"#))
            })
            .unwrap()
            .unwrap();
        store.close_seat_record(attempt, 3).unwrap();
    }
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO panel_round
                   (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
                 VALUES ('verdict',0,'{}','{}','snapshot',0,1);
                 INSERT INTO member_verdict
                   (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES ('verdict',0,'a','a','{}',0,'[]',4);
                 UPDATE llm_attempt SET state='replied' WHERE attempt_id='a';
                 UPDATE consult SET phase='done',updated_at=4 WHERE consult_id='verdict';",
            )
        })
        .unwrap();
    assert_eq!(store.prune_terminal_consults(5, 1).unwrap(), 1);
    assert!(store.list_seat_record_items("a").unwrap().is_empty());
    assert_eq!(store.list_seat_record_items("b").unwrap().len(), 1);
    store
        .with_read(|conn| {
            let closed: Vec<String> = conn
                .prepare("SELECT attempt_id FROM seat_record_close")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(closed, vec![String::from("b")]);
            let verdict_count: i64 =
                conn.query_row("SELECT count(*) FROM member_verdict", [], |row| row.get(0))?;
            assert_eq!(verdict_count, 0);
            Ok(())
        })
        .unwrap();
}

/// A seat whose next round continues its answered session runs that round as a
/// new attempt on the same session id (`SeatSessionPlan::Continue`). Recording
/// in that round must land on the live attempt, not on the answered one.
#[test]
fn continued_seat_session_records_on_the_live_round() {
    let (_dir, store) = store();
    seed_attempt(&store, "r0", "verdict", "fanout", "replied", Some(Claim));
    seed_attempt(&store, "r1", "verdict", "fanout", "sent", Some(Claim));
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE llm_attempt SET round=1 WHERE attempt_id='r1';
                 UPDATE llm_attempt SET session_id='session-seat', subject_key='slot0' WHERE attempt_id IN ('r0','r1');",
            )
        })
        .unwrap();
    let outcome = store
        .record_seat_item_by_session("session-seat", Claim, 2, || {
            Ok(record("c1", r#"{"id":"c1"}"#))
        })
        .unwrap();
    assert_eq!(
        outcome,
        Ok(SeatRecordAck {
            item_id: "c1".into(),
            live_count: 1,
        }),
        "the round-1 seat must be able to record on its continued session"
    );
    assert_eq!(store.list_seat_record_items("r1").unwrap().len(), 1);
    assert!(store.list_seat_record_items("r0").unwrap().is_empty());
}

/// A same-model reseat after a pre-start refusal keeps the refused attempt's
/// session for its replacement at the same strike. Recording on that session
/// must reach the replacement, not the refused attempt.
#[test]
fn same_model_reseat_records_on_the_replacement() {
    let (_dir, store) = store();
    seed_attempt(&store, "refused", "spec", "fanout", "failed", Some(Finding));
    seed_attempt(&store, "reseat", "spec", "fanout", "sent", Some(Finding));
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE llm_attempt SET replacement_n=1 WHERE attempt_id='reseat';
                 UPDATE llm_attempt SET session_id='session-reseat', subject_key='slot0' WHERE attempt_id IN ('refused','reseat');",
            )
        })
        .unwrap();
    let outcome = store
        .record_seat_item_by_session("session-reseat", Finding, 2, || {
            Ok(record("f1", r#"{"id":"f1"}"#))
        })
        .unwrap();
    assert_eq!(
        outcome.map(|ack| ack.item_id),
        Ok("f1".to_owned()),
        "the reseated attempt must be able to record on the shared session"
    );
    assert_eq!(store.list_seat_record_items("reseat").unwrap().len(), 1);
    assert!(store.list_seat_record_items("refused").unwrap().is_empty());
}

/// Once every attempt on a shared session is settled, a late call is refused as
/// settled against the newest one rather than recorded anywhere.
#[test]
fn settled_shared_session_refuses_late_records() {
    let (_dir, store) = store();
    seed_attempt(&store, "r0", "verdict", "fanout", "replied", Some(Claim));
    seed_attempt(&store, "r1", "verdict", "fanout", "replied", Some(Claim));
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE llm_attempt SET round=1, created_at=2 WHERE attempt_id='r1';
                 UPDATE llm_attempt SET session_id='session-done', subject_key='slot0' WHERE attempt_id IN ('r0','r1');",
            )
        })
        .unwrap();
    assert_eq!(
        store
            .record_seat_item_by_session("session-done", Claim, 3, || {
                panic!("a refused call must not decode its payload")
            })
            .unwrap(),
        Err(AttemptSettled)
    );
    for attempt in ["r0", "r1"] {
        assert!(store.list_seat_record_items(attempt).unwrap().is_empty());
    }
}

/// A same-strike replacement takes over the stopped run's whole record,
/// withdrawals included.
#[test]
fn same_strike_replacement_copies_the_whole_record() {
    let (_dir, store) = store();
    seed_attempt(&store, "a", "verdict", "fanout", "sent", Some(Claim));
    let write = |now, input| {
        store
            .record_seat_item_by_session("session-a", Claim, now, || Ok(input))
            .unwrap()
            .unwrap()
    };
    write(2, record("kept", r#"{"id":"kept"}"#));
    write(3, record("gone", r#"{"id":"gone"}"#));
    write(4, withdraw("gone", "the evidence changed"));
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE llm_attempt SET state='failed' WHERE attempt_id='a';
                 UPDATE consult SET round=0, phase_epoch=0 WHERE consult_id='verdict';",
            )
        })
        .unwrap();
    let payload = r#"{"prompt":"retry"}"#;
    let input = prefrontal_core::consult::PrepareLlmAttemptInput {
        attempt_id: "a-r1".into(),
        consult_id: "verdict".into(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "a".into(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        send_payload_json: payload.into(),
        payload_digest: prefrontal_core::consult::payload_digest(payload).unwrap(),
        registry_context_json: Some(r#"{"seat_recording":"record_claim"}"#.into()),
        session_id: "session-a-r1".into(),
        send_id: "send-a-r1".into(),
        next_action_at: 5,
    };
    assert!(matches!(
        store.retry_failed_provider_attempt("a", &input, 5).unwrap(),
        prefrontal_core::consult::FenceOutcome::Applied(_)
    ));
    let original = store.list_seat_record_items("a").unwrap();
    let copied = store.list_seat_record_items("a-r1").unwrap();
    assert_eq!(copied.len(), 2);
    for (from, to) in original.iter().zip(&copied) {
        assert_eq!(to.attempt_id, "a-r1");
        assert_eq!(
            (&to.item_id, to.seq, &to.body_json, to.withdrawn, &to.reason),
            (
                &from.item_id,
                from.seq,
                &from.body_json,
                from.withdrawn,
                &from.reason
            )
        );
    }
    assert!(copied[1].withdrawn);
}
