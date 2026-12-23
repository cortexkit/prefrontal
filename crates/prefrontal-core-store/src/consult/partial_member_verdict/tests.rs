use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{FenceOutcome, ProbeDisposition, WriteOnceOutcome};
use serde_json::json;

use super::super::tests::{attempt, create, send, to_fanout, TestDb};
use super::PartialMemberVerdictOutcome::{PanelNotSettled, Recorded};
use super::*;
use crate::{SeatRecordInput, SeatRecordTool};

const CONSULT: &str = "ct-partial";
const MEMBER: &str = "slot0:original";
const VERDICT: &str = r#"{"verdict_status":"partial","narrative":"","claims":[{"id":"z"}]}"#;
const FLAGS: &str = "[]";

fn fixture(label: &str) -> (TestDb, AlfonsoCoreStore) {
    let db = TestDb::new(label);
    let store = db.open();
    create(&store, CONSULT, 1);
    to_fanout(&store, CONSULT, 2);
    // Keep the basis distinguishable from the attempt's input watermark.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE panel_round SET evidence_watermark=7 WHERE consult_id=?1",
                [CONSULT],
            )?;
            Ok(())
        })
        .unwrap();
    (db, store)
}

fn input(id: &str, member: &str, n: i64) -> PrepareLlmAttemptInput {
    let mut result = attempt(id, CONSULT, ConsultPhase::Fanout, 0, member, n, 0);
    result.registry_context_json =
        Some(json!({"seat_recording":"record_claim","forced_final":true}).to_string());
    result
}

fn reseat() -> PrepareLlmAttemptInput {
    let mut result = input("reseated", "slot0:spare", 1);
    result.registry_context_json = Some(json!({"replaces_subject":MEMBER}).to_string());
    result
}

fn prepare(store: &AlfonsoCoreStore, input: &PrepareLlmAttemptInput) {
    assert!(matches!(
        store.prepare_llm_attempt(input, 4).unwrap(),
        WriteOnceOutcome::Inserted(_)
    ));
}

fn fail(store: &AlfonsoCoreStore, id: &str) -> LlmAttemptRecord {
    let FenceOutcome::Applied(row) = store
        .reject_llm_attempt_reply(id, r#"{"code":"session_error"}"#, None, 10)
        .unwrap()
    else {
        panic!("expected a failed attempt");
    };
    assert_eq!(row.state, LlmAttemptState::Failed);
    // The rejection returns a lean record. Snapshot the full record so the
    // no-change assertions also protect the attempt's frozen body.
    store.get_llm_attempt(id).unwrap().unwrap()
}

fn failed_member(store: &AlfonsoCoreStore) -> LlmAttemptRecord {
    prepare(store, &input("leaf", MEMBER, 1));
    send(store, "leaf", 5);
    fail(store, "leaf")
}

fn recorded_at(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT created_at FROM member_verdict WHERE consult_id=?1 AND member_key=?2",
                params![CONSULT, MEMBER],
                |r| r.get(0),
            )
        })
        .unwrap()
}

#[test]
fn successor_only_carries_live_items_on_insert() {
    for carry in [false, true] {
        let (_db, store) = fixture("successor-recording");
        prepare(&store, &input("leaf", MEMBER, 1));
        send(&store, "leaf", 5);
        let write = |session: &str, time, command| {
            store
                .record_seat_item_by_session(session, SeatRecordTool::Claim, time, || Ok(command))
                .unwrap()
                .unwrap()
        };
        let withdraw = |id: &str| SeatRecordInput::Withdraw {
            item_id: id.into(),
            reason: "retracted".into(),
        };
        for (i, id) in ["z", "b", "a"].into_iter().enumerate() {
            write(
                "session-leaf",
                6 + i as i64,
                SeatRecordInput::Record {
                    item_id: id.into(),
                    body_json: json!({"id":id}).to_string(),
                },
            );
        }
        write("session-leaf", 9, withdraw("b"));
        store.close_seat_record("leaf", 9).unwrap();
        fail(&store, "leaf");
        let original = store.list_seat_record_items("leaf").unwrap();
        let successor = input("successor", MEMBER, 2);
        store
            .create_successor("leaf", &successor, carry, 11)
            .unwrap()
            .unwrap();
        let rows = store.list_seat_record_items("successor").unwrap();
        let expected: Vec<_> = original
            .iter()
            .filter(|row| carry && !row.withdrawn)
            .cloned()
            .map(|mut row| {
                row.attempt_id = "successor".into();
                row
            })
            .collect();
        assert_eq!(rows, expected);
        if carry {
            assert_eq!(
                rows.iter()
                    .map(|row| (row.seq, row.item_id.as_str()))
                    .collect::<Vec<_>>(),
                [(1, "z"), (3, "a")]
            );
            send(&store, "successor", 12);
            write("session-successor", 13, withdraw("z"));
            let withdrawn = store.list_seat_record_items("successor").unwrap();
            store
                .create_successor("leaf", &successor, true, 14)
                .unwrap()
                .unwrap();
            assert!(withdrawn[0].withdrawn);
            assert_eq!(
                store.list_seat_record_items("successor").unwrap(),
                withdrawn
            );
        } else {
            // A replay cannot start carrying even if the caller now asks for it.
            store
                .create_successor("leaf", &successor, true, 14)
                .unwrap()
                .unwrap();
            assert!(store
                .list_seat_record_items("successor")
                .unwrap()
                .is_empty());
        }
        assert_eq!(store.list_seat_record_items("leaf").unwrap(), original);
    }
}

#[test]
fn own_dead_marker_is_replaced_and_replay_is_a_no_write_success() {
    let (db, store) = fixture("partial-marker");
    prepare(&store, &input("leaf", MEMBER, 3));
    send(&store, "leaf", 5);
    store
        .record_attempt_error("leaf", r#"{"code":"attempt_cap"}"#, 6)
        .unwrap();
    store
        .begin_canceling(&store.get_llm_attempt("leaf").unwrap().unwrap(), 7)
        .unwrap();
    store.mark_cancel_attempted("leaf", 15, 8, 8).unwrap();
    let settled = store
        .settle_canceling("leaf", ProbeDisposition::Active, 16)
        .unwrap();
    assert_eq!(settled.state, LlmAttemptState::Dead);
    let dead = store.get_llm_attempt("leaf").unwrap().unwrap();
    let marker = store.list_verdicts_by_round(CONSULT, 0).unwrap().remove(0);
    assert_eq!(marker.attempt_id, "leaf");
    assert_eq!(marker.verdict_json, r#"{"dead_member":true}"#);

    assert_eq!(
        store
            .record_partial_member_verdict("leaf", MEMBER, VERDICT, FLAGS, 17)
            .unwrap(),
        Recorded
    );
    let saved = store.list_verdicts_by_round(CONSULT, 0).unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].attempt_id, "leaf");
    assert_eq!(saved[0].based_on, 7);
    assert_eq!(saved[0].verdict_json, VERDICT);
    assert_eq!(saved[0].ingest_flags_json, FLAGS);
    assert_eq!(recorded_at(&store), 17);
    drop(store);

    let store = db.open();
    assert_eq!(
        store
            .record_partial_member_verdict(
                "leaf",
                MEMBER,
                r#"{"verdict_status":"partial","claims":[]}"#,
                "[{}]",
                18
            )
            .unwrap(),
        Recorded
    );
    assert_eq!(store.list_verdicts_by_round(CONSULT, 0).unwrap(), saved);
    assert_eq!(recorded_at(&store), 17);
    assert_eq!(store.get_llm_attempt("leaf").unwrap().unwrap(), dead);
}

#[test]
fn waiting_fanout_in_the_current_epoch_blocks_partial() {
    let (_db, store) = fixture("partial-waiting");
    let leaf = failed_member(&store);
    prepare(&store, &input("other", "slot1:other", 1));
    let assert_waiting = |state| {
        assert_eq!(
            store.get_llm_attempt("other").unwrap().unwrap().state,
            state
        );
        assert_eq!(
            store
                .record_partial_member_verdict("leaf", MEMBER, VERDICT, FLAGS, 12)
                .unwrap(),
            PanelNotSettled
        );
        assert!(store.list_verdicts_by_round(CONSULT, 0).unwrap().is_empty());
        assert_eq!(store.get_llm_attempt("leaf").unwrap().unwrap(), leaf);
    };
    assert_waiting(LlmAttemptState::Prepared);
    send(&store, "other", 5);
    assert_waiting(LlmAttemptState::Sent);
    store
        .begin_canceling(&store.get_llm_attempt("other").unwrap().unwrap(), 6)
        .unwrap();
    assert_waiting(LlmAttemptState::Canceling);
    fail(&store, "other");
    // Recheck the panel in the write transaction: the other slot now has a waiting
    // successor, even though both slots had failed when partial recording was decided.
    store
        .create_successor("other", &input("other-retry", "slot1:other", 2), false, 11)
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .record_partial_member_verdict("leaf", MEMBER, VERDICT, FLAGS, 12)
            .unwrap(),
        PanelNotSettled
    );
    assert!(store.list_verdicts_by_round(CONSULT, 0).unwrap().is_empty());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET phase_epoch=phase_epoch-1 WHERE attempt_id='other-retry'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .record_partial_member_verdict("leaf", MEMBER, VERDICT, FLAGS, 13)
            .unwrap(),
        Recorded
    );
}

#[test]
fn only_a_failed_or_dead_current_panel_leaf_is_eligible() {
    let (_db, store) = fixture("partial-eligibility");
    prepare(&store, &input("leaf", MEMBER, 1));
    let record = |id, member| {
        store
            .record_partial_member_verdict(id, member, VERDICT, FLAGS, 11)
            .unwrap()
    };
    assert_eq!(record("leaf", MEMBER), PanelNotSettled);
    assert_eq!(record("absent", MEMBER), PanelNotSettled);
    send(&store, "leaf", 5);
    let leaf = fail(&store, "leaf");
    assert_eq!(record("leaf", "slot1:wrong"), PanelNotSettled);
    prepare(&store, &input("rulings", "rulings", 1));
    send(&store, "rulings", 5);
    fail(&store, "rulings");
    assert_eq!(record("rulings", "rulings"), PanelNotSettled);
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase_epoch=phase_epoch+1 WHERE consult_id=?1",
                [CONSULT],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(record("leaf", MEMBER), PanelNotSettled);
    assert!(store.list_verdicts_by_round(CONSULT, 0).unwrap().is_empty());
    assert_eq!(store.get_llm_attempt("leaf").unwrap().unwrap(), leaf);
}

#[test]
fn partial_and_recovery_exclude_each_other_in_both_commit_orders() {
    for (name, recovery) in [
        ("successor", input("successor", MEMBER, 2)),
        ("reseat", reseat()),
        ("provider-retry", input("provider-retry", MEMBER, 1)),
    ] {
        for partial_first in [true, false] {
            let (_db, store) = fixture("partial-versus-recovery");
            let leaf = failed_member(&store);
            let record = || {
                store
                    .record_partial_member_verdict("leaf", MEMBER, VERDICT, FLAGS, 13)
                    .unwrap()
            };
            let recover = || match name {
                "successor" => store
                    .create_successor("leaf", &recovery, true, 12)
                    .map(|row| row.is_some()),
                "reseat" => store
                    .prepare_llm_attempt(&recovery, 12)
                    .map(|outcome| matches!(outcome, WriteOnceOutcome::Inserted(_))),
                _ => store
                    .retry_failed_provider_attempt("leaf", &recovery, 12)
                    .map(|outcome| matches!(outcome, FenceOutcome::Applied(_))),
            };
            if partial_first {
                assert_eq!(record(), Recorded);
                if name == "provider-retry" {
                    assert!(!recover().unwrap());
                } else {
                    assert!(recover()
                        .unwrap_err()
                        .to_string()
                        .contains("partial verdict"));
                }
                assert!(store
                    .get_llm_attempt(&recovery.attempt_id)
                    .unwrap()
                    .is_none());
                assert_eq!(store.get_llm_attempt("leaf").unwrap().unwrap(), leaf);
                assert_eq!(
                    store.list_verdicts_by_round(CONSULT, 0).unwrap()[0].verdict_json,
                    VERDICT
                );
            } else {
                assert!(recover().unwrap());
                assert_eq!(record(), PanelNotSettled);
                // Settling a replacement does not turn its predecessor back into a leaf.
                send(&store, &recovery.attempt_id, 14);
                fail(&store, &recovery.attempt_id);
                assert_eq!(record(), PanelNotSettled);
                assert!(store.list_verdicts_by_round(CONSULT, 0).unwrap().is_empty());
            }
        }
    }
}

#[test]
fn another_attempts_marker_or_verdict_conflicts() {
    for existing in [r#"{"dead_member":true}"#, r#"{"verdict_status":"final"}"#] {
        let (_db, store) = fixture("partial-conflict");
        failed_member(&store);
        let successor = input("successor", MEMBER, 2);
        store
            .create_successor("leaf", &successor, false, 11)
            .unwrap()
            .unwrap();
        send(&store, "successor", 12);
        let failed = fail(&store, "successor");
        store.with_conn(|conn| {
            conn.execute(
                "INSERT INTO member_verdict (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES (?1,0,?2,'leaf',?3,7,'{}',11)",
                params![CONSULT, MEMBER, existing],
            )?;
            Ok(())
        }).unwrap();
        let before = store.list_verdicts_by_round(CONSULT, 0).unwrap();
        let error = store
            .record_partial_member_verdict("successor", MEMBER, VERDICT, FLAGS, 13)
            .unwrap_err();
        assert!(error.to_string().contains("member_verdict_conflict"));
        assert_eq!(store.list_verdicts_by_round(CONSULT, 0).unwrap(), before);
        assert_eq!(store.get_llm_attempt("successor").unwrap().unwrap(), failed);
    }
}

#[test]
fn partial_designation_depends_on_consult_kind() {
    let spec_flags = r#"{"schema":"spec-member-reply-v1","partial":true}"#;
    let spec_verdict = r#"{"proposed_sections":[],"findings":[]}"#;
    for (kind, invalid, valid) in [
        ("verdict", (spec_verdict, spec_flags), (VERDICT, FLAGS)),
        ("spec", (VERDICT, FLAGS), (spec_verdict, spec_flags)),
    ] {
        let (_db, store) = fixture("partial-predicates");
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE consult SET consult_kind=?1 WHERE consult_id=?2",
                    params![kind, CONSULT],
                )?;
                Ok(())
            })
            .unwrap();
        let leaf = failed_member(&store);
        assert!(store
            .record_partial_member_verdict("leaf", MEMBER, invalid.0, invalid.1, 13)
            .is_err());
        assert!(store.list_verdicts_by_round(CONSULT, 0).unwrap().is_empty());
        assert_eq!(
            store
                .record_partial_member_verdict("leaf", MEMBER, valid.0, valid.1, 14)
                .unwrap(),
            Recorded
        );
        let saved = store.list_verdicts_by_round(CONSULT, 0).unwrap().remove(0);
        assert_eq!(saved.verdict_json, valid.0);
        assert_eq!(saved.ingest_flags_json, valid.1);
        assert_eq!(store.get_llm_attempt("leaf").unwrap().unwrap(), leaf);
        assert!(store
            .prepare_llm_attempt(&reseat(), 15)
            .unwrap_err()
            .to_string()
            .contains("partial verdict"));
    }
}
