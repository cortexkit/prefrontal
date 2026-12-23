use super::*;
use crate::catalog_hold::{active_turn, SeatCatalogClaim, SeatCatalogWrite};

const SEAT: &str = "seat";

fn record(state: &str, revision: u64) -> Value {
    json!({"attemptId":SEAT, "ordinal":1, "hold":{"id":"hold-1", "revision":revision, "state":state,
        "kind":{"type":"continuation", "stopped_run_id":"run-1"}}})
}

fn context(store: &AlfonsoCoreStore) -> Value {
    let row = store.get_llm_attempt(SEAT).unwrap().unwrap();
    serde_json::from_str(&row.registry_context_json.unwrap()).unwrap()
}

fn seat(db: &TestDb, acknowledged: bool) -> (AlfonsoCoreStore, String) {
    let store = db.open();
    create(&store, SEAT, 1);
    store
        .prepare_llm_attempt(
            &attempt(SEAT, SEAT, ConsultPhase::Classify, -1, "", 1, 0),
            2,
        )
        .unwrap();
    if acknowledged {
        send(&store, SEAT, 3);
    }
    let send_id = store.get_llm_attempt(SEAT).unwrap().unwrap().send_id;
    (store, send_id)
}

fn write<'a>(
    state: LlmAttemptState,
    active_send: &'a str,
    hold: Option<(&'a str, u64)>,
    record: &'a Value,
) -> SeatCatalogWrite<'a> {
    SeatCatalogWrite {
        attempt_id: SEAT,
        state,
        active_send,
        hold,
        record,
        next_action_at: 50,
    }
}

#[test]
fn a_hold_change_needs_the_state_send_and_hold_it_was_read_with() {
    let db = TestDb::new("seat-catalog-hold");
    let (store, sent) = seat(&db, true);
    let waiting = record("waiting", 0);
    use LlmAttemptState::{Prepared, Sent};
    for (state, active, hold) in [
        (Prepared, sent.as_str(), None),
        (Sent, "another-send", None),
        (Sent, sent.as_str(), Some(("hold-1", 0))),
        (LlmAttemptState::Canceling, sent.as_str(), None),
    ] {
        assert!(!store
            .write_seat_catalog(&write(state, active, hold, &waiting))
            .unwrap());
    }
    assert!(store
        .write_seat_catalog(&write(Sent, &sent, None, &waiting))
        .unwrap());
    assert_eq!(context(&store)["catalogTurn"], waiting);
    assert_eq!(
        store.get_llm_attempt(SEAT).unwrap().unwrap().next_action_at,
        50
    );
    let released = record("released", 1);
    for hold in [None, Some(("hold-1", 7)), Some(("hold-0", 0))] {
        assert!(!store
            .write_seat_catalog(&write(Sent, &sent, hold, &released))
            .unwrap());
    }
    assert!(store
        .write_seat_catalog(&write(Sent, &sent, Some(("hold-1", 0)), &released))
        .unwrap());
}

#[test]
fn a_continuation_is_claimed_once_for_its_stopped_run() {
    let db = TestDb::new("seat-catalog-claim");
    let (store, sent) = seat(&db, true);
    let released = record("released", 1);
    let bound = record("released", 2);
    let marker = json!({"attemptId":SEAT, "sendId":"next-send", "continuationSeq":1});
    let claim = |hold: Option<(&str, u64)>, run: &str| {
        store
            .claim_seat_catalog_send(
                &write(LlmAttemptState::Sent, &sent, hold, &bound),
                &SeatCatalogClaim {
                    send: Some(&marker),
                    stopped_run: Some(run),
                },
            )
            .unwrap()
    };
    assert!(!claim(None, "run-1"), "nothing was released");
    assert!(store
        .write_seat_catalog(&write(LlmAttemptState::Sent, &sent, None, &released))
        .unwrap());
    assert!(!claim(Some(("hold-1", 1)), "run-0"), "another run stopped");
    assert!(claim(Some(("hold-1", 1)), "run-1"));
    assert!(!claim(Some(("hold-1", 1)), "run-1"), "claimed already");
    let after = context(&store);
    assert_eq!(after["catalogSend"], marker);
    assert_eq!(
        active_turn(SEAT, &after).unwrap().1["sendId"],
        "next-send",
        "the attempt follows its newest send"
    );
}

#[test]
fn a_cancellation_beats_the_claim_and_keeps_its_fields() {
    let db = TestDb::new("seat-catalog-cancel");
    let (store, sent) = seat(&db, true);
    let released = record("released", 1);
    assert!(store
        .write_seat_catalog(&write(LlmAttemptState::Sent, &sent, None, &released))
        .unwrap());
    let row = store.get_llm_attempt(SEAT).unwrap().unwrap();
    store.begin_canceling(&row, 40).unwrap();
    let bound = record("released", 2);
    for state in [LlmAttemptState::Sent, LlmAttemptState::Canceling] {
        assert!(!store
            .claim_seat_catalog_send(
                &write(state, &sent, Some(("hold-1", 1)), &bound),
                &SeatCatalogClaim {
                    send: None,
                    stopped_run: Some("run-1"),
                },
            )
            .unwrap());
    }
    let row = store.get_llm_attempt(SEAT).unwrap().unwrap();
    assert_eq!(row.state, LlmAttemptState::Canceling);
    assert_eq!(row.cancel_requested_at, Some(40));
    assert_eq!(context(&store)["catalogTurn"], released);
}

#[test]
fn a_paused_consult_claims_nothing_and_a_prepared_attempt_continues_nothing() {
    for acknowledged in [true, false] {
        let db = TestDb::new("seat-catalog-pause");
        let (store, sent) = seat(&db, acknowledged);
        let state = store.get_llm_attempt(SEAT).unwrap().unwrap().state;
        let released = record("released", 1);
        assert!(store
            .write_seat_catalog(&write(state, &sent, None, &released))
            .unwrap());
        if acknowledged {
            store
                .with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO consult_pause(pause_id,consult_id,paused_by,paused_at,reason)
                         VALUES('pause',?1,'operator',4,'fixture')",
                        [SEAT],
                    )
                })
                .unwrap();
        }
        let bound = record("released", 2);
        assert!(!store
            .claim_seat_catalog_send(
                &write(state, &sent, Some(("hold-1", 1)), &bound),
                &SeatCatalogClaim {
                    send: None,
                    stopped_run: Some("run-1"),
                },
            )
            .unwrap());
    }
}

#[test]
fn a_trust_change_wakes_only_waiting_seats() {
    for (state, woken) in [("waiting", 1), ("released", 0), ("episode", 0)] {
        let db = TestDb::new("seat-catalog-wake");
        let (store, sent) = seat(&db, true);
        let hold = record(state, 0);
        assert!(store
            .write_seat_catalog(&write(LlmAttemptState::Sent, &sent, None, &hold))
            .unwrap());
        assert_eq!(store.wake_waiting_catalog_seats(20).unwrap(), woken);
        let due = store.get_llm_attempt(SEAT).unwrap().unwrap().next_action_at;
        assert_eq!(due, if woken == 1 { 20 } else { 50 });
    }
}
