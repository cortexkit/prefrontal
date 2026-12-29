use serde_json::{json, Value};

use super::super::Row;
use super::keep_time_left;
use crate::agent_move::chat_switches::tests::{computer, first_computer, FIRST_CUT};

/// The Fonso is frozen at 100 on A and installed at 201 on B.
#[test]
fn a_waiting_default_keeps_the_time_it_had_left_on_the_other_clock() {
    let a = first_computer();
    let policy = |until: i64| {
        json!({"mode": "veto_window", "waitUntil": until, "effectiveAutonomy": 0.5}).to_string()
    };
    for (id, until, answered) in [("waits", 220, "NULL"), ("answered", 150, "50")] {
        a.sql(&format!(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,
                default_decision,asked_at,answered_at,silence_policy_json)
             VALUES('{id}','user','ses_a','head','Send it?','Send it',10,{answered},'{}');",
            policy(until)
        ));
    }
    // For a supervisor the policy holds the time the person will have, 120 here.
    a.sql(&format!(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,
            default_decision,asked_at,supervisor_agent_id,silence_policy_json)
         VALUES('supervised','supervisor','ses_a','head','Send it?','Send it',10,'other','{}');",
        policy(120)
    ));
    let package = a.export(FIRST_CUT);
    let deadlines = "SELECT request_id||' '||(silence_policy_json->>'$.waitUntil')||' '||asked_at
        FROM ask_requests ORDER BY request_id";

    let b = computer("b");
    b.receive(&package, "/b");
    assert_eq!(
        b.list(deadlines),
        ["answered 150 10", "supervised 321 10", "waits 321 10"]
    );
    let due = |now| b.store.due_user_veto_request_ids(now, 8).unwrap();
    assert!(due(320).is_empty());

    // An older source doesn't say what its clock showed.
    let (mut header, frames) = package;
    header.frozen_at_ms = None;
    let c = computer("c");
    c.receive(&(header, frames), "/c");
    assert_eq!(c.list(deadlines)[2], "waits 220 10");
}

#[test]
fn sleep_during_export_moves_a_frozen_deadline_only_on_local_thaw() {
    use crate::agent_move::chat_switches::tests::End;
    use crate::CountdownClock;
    use prefrontal_core::ask::store::AskStore;

    const MINUTE: i64 = 60_000;
    let from = 1_000;
    let original = from + 30 * MINUTE;
    let woke = from + 60 * MINUTE;
    for abort in [true, false] {
        let a = first_computer();
        for (id, session, agent) in [("moving", "ses_a", "head"), ("local", "ses_b", "other")] {
            let policy = json!({"mode":"veto_window","waitUntil":original,"effectiveAutonomy":0.5});
            a.sql(&format!(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,
                   default_decision,asked_at,silence_policy_json)
                 VALUES('{id}','user','{session}','{agent}','Send it?','Send it',10,'{policy}');"
            ));
        }
        a.export(FIRST_CUT);
        let store = &a.store;
        let deadline = |id| {
            store
                .get(id)
                .unwrap()
                .unwrap()
                .silence_policy
                .unwrap()
                .wait_until
                .unwrap()
        };
        let pass = |until| {
            let sleeps = store
                .sleeps_to_take_off_countdowns(&[(from, until)])
                .unwrap();
            if sleeps.is_empty() {
                return false;
            }
            let moved: Vec<_> = store
                .running_user_countdowns()
                .unwrap()
                .into_iter()
                .filter_map(|c| Some((c.clone(), c.without(&sleeps, &CountdownClock::PLAIN)?)))
                .collect();
            store.move_user_countdowns(&moved, until, until).unwrap();
            true
        };
        // A brief wake splits the sleep across two timer passes.
        assert!(pass(woke - 10 * MINUTE));
        assert!(pass(woke));
        let expected = woke + 30 * MINUTE;
        assert_eq!(deadline("moving"), original);
        assert_eq!(deadline("local"), expected);
        if abort {
            assert!(store
                .abort_agent_move(
                    "head",
                    FIRST_CUT,
                    &json!([]),
                    &json!({}),
                    &json!({}),
                    woke,
                    None
                )
                .unwrap());
            assert!(!pass(woke));
            assert_eq!(deadline("moving"), expected);
            assert_eq!(deadline("local"), expected);
            assert!(store
                .proceed_elapsed_veto("moving", expected - 1, None)
                .unwrap()
                .is_none());
        } else {
            a.release(FIRST_CUT, End::Moved, woke);
            assert!(store.get("moving").unwrap().is_none());
        }
        assert!(a
            .list("SELECT request_id FROM ask_frozen_countdown")
            .is_empty());
    }
}

#[test]
fn a_clock_that_is_behind_takes_no_time_away() {
    let mut row: Row = [
        "answered_at",
        "canceled_at",
        "consumed_at",
        "auto_proceeded_at",
    ]
    .map(|end| (end.to_owned(), Value::Null))
    .into();
    row.insert("recipient_kind".into(), "user".into());
    let policy = json!({"waitUntil": 220}).to_string();
    row.insert("silence_policy_json".into(), policy.clone().into());
    keep_time_left(&mut row, 100, 50);
    assert_eq!(row["silence_policy_json"], Value::from(policy));
}
