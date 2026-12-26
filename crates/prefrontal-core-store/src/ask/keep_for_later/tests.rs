use super::*;
use crate::ask::tests::{fresh_store, refs_input};
use prefrontal_core::ask::{store::AskStore, AskSilencePolicy, SilencePolicyMode};

const MINUTE: i64 = 60_000;
const NOTE: &str = "Waits on the pricing decision.";

fn file(store: &AlfonsoCoreStore, id: &str, deadline: i64) {
    let mut input = refs_input(id);
    input.default_decision = Some("Ship it".into());
    input.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(deadline),
        effective_autonomy: 0.5,
    });
    store.record(&input).unwrap();
}

fn read(store: &AlfonsoCoreStore, id: &str) -> Value {
    let ask = store.get(id).unwrap().unwrap();
    store.ask_wire_projection(&ask).unwrap()
}

#[test]
fn a_question_kept_for_later_waits_and_goes_on_with_the_time_it_had_left() {
    let store = fresh_store("ask-kept-countdown");
    let keep = KeepForLaterChange::Keep;
    for (id, kept_at, left) in [
        ("plenty", 10 * MINUTE, 20 * MINUTE),
        ("little", 29 * MINUTE, MIN_COUNTDOWN_AFTER_KEEPING_MS),
    ] {
        file(&store, id, 30 * MINUTE);
        store
            .set_ask_keep_for_later(id, keep(None), kept_at)
            .unwrap();
        // Changing the note later doesn't use up any of the time.
        store
            .set_ask_keep_for_later(id, keep(Some(NOTE)), 60 * MINUTE)
            .unwrap();
        let week = 7 * 24 * 60 * MINUTE;
        assert!(store.due_user_veto_request_ids(week, 8).unwrap().is_empty());
        assert!(store
            .proceed_elapsed_veto(id, week, None)
            .unwrap()
            .is_none());
        let kept = read(&store, id);
        assert_eq!(kept["silencePolicy"]["mode"], "veto_window", "{kept}");
        assert!(kept["silencePolicy"].get("waitUntil").is_none(), "{kept}");

        store
            .set_ask_keep_for_later(id, KeepForLaterChange::Clear, week)
            .unwrap();
        assert_eq!(read(&store, id)["silencePolicy"]["waitUntil"], week + left);
        assert!(store
            .proceed_elapsed_veto(id, week + left - 1, None)
            .unwrap()
            .is_none());
        assert!(store
            .proceed_elapsed_veto(id, week + left, None)
            .unwrap()
            .is_some());
    }
}

#[test]
fn a_change_to_a_kept_question_starts_a_countdown_that_stands_still_too() {
    let store = fresh_store("ask-kept-update");
    file(&store, "kept", 30 * MINUTE);
    store
        .set_ask_keep_for_later("kept", KeepForLaterChange::Keep(Some(NOTE)), 10 * MINUTE)
        .unwrap();
    let mut changed = refs_input("kept");
    changed.question = "Which of the two?".into();
    let updated = store
        .update_user_ask(
            &crate::UpdateUserAskInput {
                request_id: "kept".into(),
                asker_session_id: changed.asker_session_id,
                question: changed.question,
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                default_decision: Some("Ship it".into()),
                options: None,
                answer_kind: None,
                urgency: None,
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::VetoWindow,
                    wait_until: Some(52 * MINUTE),
                    effective_autonomy: 0.5,
                }),
                attachments: None,
                artifact_ids: None,
                at: 40 * MINUTE,
            },
            4096,
        )
        .unwrap();
    assert!(matches!(updated, crate::UpdateUserAskResult::Updated(_)));
    let kept = read(&store, "kept");
    assert!(kept["silencePolicy"].get("waitUntil").is_none(), "{kept}");
    assert_eq!(kept["kept_for_later"]["note"], NOTE);

    store
        .set_ask_keep_for_later("kept", KeepForLaterChange::Clear, 100 * MINUTE)
        .unwrap();
    assert_eq!(
        read(&store, "kept")["silencePolicy"]["waitUntil"],
        112 * MINUTE
    );
}

/// The asker's update makes these questions mere information, which proceed at once when nobody
/// touched them.
#[test]
fn an_update_never_closes_a_question_that_the_person_put_aside_or_asked_back_on() {
    let store = fresh_store("ask-kept-fyi");
    for id in ["untouched", "kept", "asked-back"] {
        file(&store, id, 30 * MINUTE);
    }
    store
        .set_ask_keep_for_later("kept", KeepForLaterChange::Keep(None), 10 * MINUTE)
        .unwrap();
    store
        .request_ask_clarification("asked-back", "Which one?", 10 * MINUTE)
        .unwrap();
    for (id, closes) in [("untouched", true), ("kept", false), ("asked-back", false)] {
        let input = refs_input(id);
        let updated = store
            .update_user_ask(
                &crate::UpdateUserAskInput {
                    request_id: id.into(),
                    asker_session_id: input.asker_session_id,
                    question: "I shipped it.".into(),
                    context: None,
                    why_it_matters: None,
                    reversibility: None,
                    scope: None,
                    material_damage: None,
                    default_decision: Some("Ship it".into()),
                    options: None,
                    answer_kind: None,
                    urgency: None,
                    silence_policy: Some(AskSilencePolicy {
                        mode: SilencePolicyMode::Fyi,
                        wait_until: None,
                        effective_autonomy: 0.9,
                    }),
                    attachments: None,
                    artifact_ids: None,
                    at: 20 * MINUTE,
                },
                4096,
            )
            .unwrap();
        let crate::UpdateUserAskResult::Updated(ask) = updated else {
            panic!("{id}: {updated:?}");
        };
        assert_eq!(ask.auto_proceeded_at.is_some(), closes, "{id}");
        let policy = ask.silence_policy.unwrap();
        assert_eq!(policy.mode == SilencePolicyMode::Fyi, closes, "{id}");
        assert_eq!(policy.wait_until, None, "{id}");
    }
}

#[test]
fn the_note_stays_readable_in_the_closed_question() {
    let store = fresh_store("ask-kept-note");
    file(&store, "answered", 30 * MINUTE);
    store.record(&refs_input("without-a-default")).unwrap();
    for id in ["answered", "without-a-default"] {
        store
            .set_ask_keep_for_later(id, KeepForLaterChange::Keep(Some(NOTE)), 10 * MINUTE)
            .unwrap();
        assert!(read(&store, id).get("kept_note").is_none());
        store
            .persist_answer_by(id, "Ship it", 20 * MINUTE, None)
            .unwrap();
        let closed = read(&store, id);
        assert_eq!(closed["kept_note"], NOTE, "{closed}");
        assert!(closed.get("kept_for_later").is_none(), "{closed}");
    }
}

/// Earlier versions wrote the mark and left the deadline as it was.
#[test]
fn a_question_kept_by_an_earlier_version_stops_its_countdown_once() {
    let store = fresh_store("ask-kept-before");
    file(&store, "kept", 30 * MINUTE);
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO ask_kept_for_later(request_id,at_ms,note) VALUES('kept',?1,?2)",
                params![10 * MINUTE, NOTE],
            )
        })
        .unwrap();
    store.stop_countdowns_of_kept_asks().unwrap();
    store.stop_countdowns_of_kept_asks().unwrap();
    assert!(store
        .due_user_veto_request_ids(60 * MINUTE, 8)
        .unwrap()
        .is_empty());
    store
        .set_ask_keep_for_later("kept", KeepForLaterChange::Clear, 60 * MINUTE)
        .unwrap();
    assert_eq!(
        read(&store, "kept")["silencePolicy"]["waitUntil"],
        80 * MINUTE
    );
}
