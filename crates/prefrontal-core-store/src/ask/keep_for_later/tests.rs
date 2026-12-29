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
fn overlapping_keep_and_clarification_stop_the_countdown_only_once() {
    let store = fresh_store("ask-kept-clarification");
    for (id, ask, keep, reply, expected) in [
        ("reply-first", 10, 40, 50, 150),
        ("clear-first", 10, 40, 110, 160),
        ("already-kept", 40, 10, 110, 160),
        ("little-left", 56, 58, 99, 115),
    ] {
        file(&store, id, 60 * MINUTE);
        let ask_back = || {
            store
                .request_ask_clarification(id, "Which one?", ask * MINUTE)
                .unwrap()
        };
        if ask < keep {
            ask_back();
        }
        store
            .set_ask_keep_for_later(id, KeepForLaterChange::Keep(None), keep * MINUTE)
            .unwrap();
        if ask > keep {
            ask_back();
        }
        let answer = || {
            store
                .append_ask_context_with_artifacts(id, "The first.", &[], &[], 4096, reply * MINUTE)
                .unwrap()
        };
        if reply < 100 {
            answer();
            assert!(read(&store, id)["silencePolicy"].get("waitUntil").is_none());
        }
        store
            .set_ask_keep_for_later(id, KeepForLaterChange::Clear, 100 * MINUTE)
            .unwrap();
        if reply > 100 {
            assert!(store
                .proceed_elapsed_veto(id, reply * MINUTE - 1, None)
                .unwrap()
                .is_none());
            answer();
        }
        let due = expected * MINUTE;
        assert_eq!(read(&store, id)["silencePolicy"]["waitUntil"], due, "{id}");
        assert!(store
            .proceed_elapsed_veto(id, due - 1, None)
            .unwrap()
            .is_none());
        assert!(store.proceed_elapsed_veto(id, due, None).unwrap().is_some());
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

#[cfg(test)]
mod notices {
    use super::*;
    use crate::inbox::{
        ActivityObservation, ClaimReply, ClaimTrigger, DndLayerKey, InboxClaim, InboxContext,
        InboxItem, InboxTarget,
    };
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use cortexkit_role_agent_inbox::read::ItemState;

    fn head_store(name: &str) -> AlfonsoCoreStore {
        let store = fresh_store(name);
        store
            .register_inbox_test_head("head", "opencode", "session-a")
            .unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
                     VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','head','opencode:session-a',1,1)",
                    [],
                )
            })
            .unwrap();
        store
    }

    fn file_question(store: &AlfonsoCoreStore, id: &str, question: &str, asked_at: i64) {
        let mut input = refs_input(id);
        input.question = question.to_string();
        input.asked_at = Some(asked_at);
        store.record(&input).unwrap();
    }

    fn kept_items(store: &AlfonsoCoreStore) -> Vec<InboxItem> {
        let ids: Vec<String> = store
            .with_read(|c| {
                let mut stmt = c.prepare(
                    "SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq",
                )?;
                let rows = stmt.query_map([crate::ASK_KEPT_FOR_LATER_FAMILY], |r| r.get(0))?;
                rows.collect()
            })
            .unwrap();
        ids.into_iter()
            .map(|id| store.inbox_get(&id).unwrap().unwrap())
            .collect()
    }

    fn body(item: &InboxItem) -> &str {
        match &item.notice.content {
            Content::Text(content) => &content.text,
            other => panic!("expected a text notice, got {other:?}"),
        }
    }

    fn claim(
        store: &AlfonsoCoreStore,
        ids: Vec<String>,
        trigger: ClaimTrigger,
        idle: bool,
        now: i64,
    ) -> ClaimReply {
        store
            .inbox_claim(&InboxClaim {
                target: InboxTarget::Head("head".to_string()),
                candidate_ids: ids,
                trigger,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".to_string(),
                    sequence: 1,
                    idle,
                    capabilities: serde_json::json!({"steer": true}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
    }

    fn notice_text(id: &str, question: &str, note: Option<&str>) -> String {
        let mut text = format!("The user keeps your question {id} for later: {question}");
        if let Some(note) = note {
            text.push_str(&format!("\nTheir note: {note}"));
        }
        text.push_str("\nIt stays open, and its default doesn't apply until they take it up again. Don't ask it again. If the note says when they want to look at it, plan by that.");
        text
    }

    #[test]
    fn keeping_with_a_note_wakes_once_with_exact_text_and_passes_dnd() {
        let store = head_store("kept-notice-wake");
        file_question(&store, "ask_noted", "Ship on Friday?", 1_000);
        store
            .set_ask_keep_for_later(
                "ask_noted",
                KeepForLaterChange::Keep(Some(NOTE)),
                10 * MINUTE,
            )
            .unwrap();

        let items = kept_items(&store);
        assert_eq!(items.len(), 1);
        let item = &items[0];
        assert_eq!(item.family, crate::ASK_KEPT_FOR_LATER_FAMILY);
        assert_eq!(item.target, InboxTarget::Head("head".to_string()));
        assert_eq!(item.notice.attention, Attention::Wake);
        assert!(
            item.dnd_exempt && item.passes_dnd(crate::inbox::DndHold::Person { started_at_ms: 0 })
        );
        assert_eq!(
            body(item),
            notice_text("ask_noted", "Ship on Friday?", Some(NOTE))
        );

        // Pressing the same thing twice sends nothing more and leaves the first waiting.
        store
            .set_ask_keep_for_later(
                "ask_noted",
                KeepForLaterChange::Keep(Some(NOTE)),
                11 * MINUTE,
            )
            .unwrap();
        let again = kept_items(&store);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].item_id, item.item_id);
        assert_eq!(again[0].state, ItemState::Pending);

        store
            .inbox_dnd_set(&DndLayerKey::UserFleet, 100 * MINUTE, 12 * MINUTE)
            .unwrap()
            .unwrap();
        match claim(
            &store,
            vec![item.item_id.clone()],
            ClaimTrigger::Wake,
            true,
            12 * MINUTE + 1,
        ) {
            ClaimReply::Claimed(claimed) => {
                assert_eq!(claimed.items.len(), 1);
                assert_eq!(claimed.items[0].item_id, item.item_id);
            }
            other => panic!("expected a wake claim through DND, got {other:?}"),
        }
    }

    #[test]
    fn a_newer_note_replaces_a_waiting_notice_so_only_the_new_one_goes_out() {
        let store = head_store("kept-notice-replace");
        file_question(&store, "ask_note", "Which region?", 1_000);
        store
            .set_ask_keep_for_later(
                "ask_note",
                KeepForLaterChange::Keep(Some("First note")),
                10 * MINUTE,
            )
            .unwrap();
        store
            .set_ask_keep_for_later(
                "ask_note",
                KeepForLaterChange::Keep(Some("Second note")),
                20 * MINUTE,
            )
            .unwrap();

        let items = kept_items(&store);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].state, ItemState::Retired);
        assert_eq!(items[0].retired_reason.as_deref(), Some("replaced"));
        assert_eq!(items[1].state, ItemState::Pending);
        assert_eq!(
            body(&items[1]),
            notice_text("ask_note", "Which region?", Some("Second note"))
        );

        match claim(
            &store,
            vec![items[1].item_id.clone()],
            ClaimTrigger::Wake,
            true,
            21 * MINUTE,
        ) {
            ClaimReply::Claimed(claimed) => {
                assert_eq!(claimed.items.len(), 1);
                assert_eq!(body(&claimed.items[0]), body(&items[1]));
                assert!(!body(&claimed.items[0]).contains("First note"));
            }
            other => panic!("expected the replacement to be claimable, got {other:?}"),
        }
    }

    #[test]
    fn keeping_without_a_note_sends_no_wake_but_rides_with_other_notices() {
        let store = head_store("kept-notice-ride");
        file_question(&store, "ask_quiet", "Ship?", 1_000);
        store
            .set_ask_keep_for_later("ask_quiet", KeepForLaterChange::Keep(None), 10 * MINUTE)
            .unwrap();

        let items = kept_items(&store);
        assert_eq!(items.len(), 1);
        let quiet = &items[0];
        assert_eq!(quiet.notice.attention, Attention::Ride);
        assert_eq!(body(quiet), notice_text("ask_quiet", "Ship?", None));
        assert!(!body(quiet).contains("Their note:"));

        // Alone it cannot start a wake turn; it stays pending for another delivery.
        assert!(matches!(
            claim(
                &store,
                vec![quiet.item_id.clone()],
                ClaimTrigger::Wake,
                true,
                11 * MINUTE
            ),
            ClaimReply::NothingClaimable
        ));
        assert_eq!(
            store.inbox_get(&quiet.item_id).unwrap().unwrap().state,
            ItemState::Pending
        );

        let anchor = store
            .inbox_insert(
                &InboxContext::core("worker_notice", Attention::Wake),
                &InboxTarget::Head("head".to_string()),
                &Notice::new(
                    "anchor-1",
                    Content::text("Worker finished"),
                    Attention::Wake,
                ),
                &[],
                12 * MINUTE,
            )
            .unwrap()
            .unwrap();
        match claim(
            &store,
            vec![
                quiet.item_id.clone(),
                anchor.item_id.clone().expect("accepted notice id"),
            ],
            ClaimTrigger::Wake,
            true,
            12 * MINUTE + 1,
        ) {
            ClaimReply::Claimed(claimed) => {
                assert_eq!(claimed.items.len(), 2);
                assert!(claimed.items.iter().any(|i| i.item_id == quiet.item_id));
            }
            other => panic!("expected the no-note notice to ride along, got {other:?}"),
        }
    }

    #[test]
    fn taking_up_again_answering_or_closing_drops_a_waiting_notice_without_sending() {
        let store = head_store("kept-notice-drop");
        for (id, question) in [
            ("ask_clear", "Keep clear?"),
            ("ask_answer", "Answer me?"),
            ("ask_close", "Close me?"),
        ] {
            file_question(&store, id, question, 1_000);
            store
                .set_ask_keep_for_later(id, KeepForLaterChange::Keep(Some(NOTE)), 10 * MINUTE)
                .unwrap();
        }
        let before: Vec<String> = kept_items(&store).into_iter().map(|i| i.item_id).collect();
        assert_eq!(before.len(), 3);

        store
            .set_ask_keep_for_later("ask_clear", KeepForLaterChange::Clear, 15 * MINUTE)
            .unwrap();
        store
            .persist_answer_by("ask_answer", "Ship", 16 * MINUTE, None)
            .unwrap();
        let closed = store
            .resolve_user_ask_as(
                "ask_close",
                "session-a",
                None,
                true,
                Some("dismissed"),
                17 * MINUTE,
                None,
            )
            .unwrap();
        assert!(
            matches!(
                closed,
                prefrontal_core::ask::types::ResolveUserAskResult::Ok(_)
            ),
            "{closed:?}"
        );

        // None of the three transitions posted another notice of this family.
        assert_eq!(kept_items(&store).len(), 3);
        for item_id in &before {
            assert!(matches!(
                claim(
                    &store,
                    vec![item_id.clone()],
                    ClaimTrigger::Wake,
                    true,
                    18 * MINUTE
                ),
                ClaimReply::NothingClaimable
            ));
            let after = store.inbox_get(item_id).unwrap().unwrap();
            assert_eq!(after.state, ItemState::Retired, "{item_id}");
            assert_eq!(
                after.retired_reason.as_deref(),
                Some("obsolete"),
                "{item_id}"
            );
        }
        // The answer notice that the answer itself wrote is untouched by us, and our
        // notices never consume an answer.
        assert!(store
            .get("ask_answer")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_none());
    }

    #[test]
    fn list_kept_for_later_asks_names_only_this_fonso_s_newest_kept_questions() {
        let store = head_store("kept-list-for-create");
        for (index, id) in ["q1", "q2", "q3", "q4"].into_iter().enumerate() {
            file_question(
                &store,
                id,
                &format!("Question {id}?"),
                1_000 + index as i64 * 1_000,
            );
        }
        // Newest of all, but never kept: it must never be named in the create reply.
        file_question(&store, "q5_plain", "Question q5_plain?", 50_000);
        let mut other = refs_input("q_other_head");
        other.asker_session_id = "another-session".into();
        other.question = "Other Fonso's question".into();
        store.record(&other).unwrap();

        for (id, at) in [
            ("q1", 10 * MINUTE),
            ("q2", 11 * MINUTE),
            ("q3", 12 * MINUTE),
            ("q4", 13 * MINUTE),
            ("q_other_head", 14 * MINUTE),
        ] {
            store
                .set_ask_keep_for_later(id, KeepForLaterChange::Keep(None), at)
                .unwrap();
        }

        let kept = store
            .list_kept_for_later_asks(
                crate::AskListScope::User {
                    session: "session-a",
                },
                3,
            )
            .unwrap();
        let ids: Vec<&str> = kept.iter().map(|ask| ask.request_id.as_str()).collect();
        assert_eq!(ids, ["q4", "q3", "q2"]);
    }
}
