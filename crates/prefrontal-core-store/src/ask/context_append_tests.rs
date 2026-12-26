use std::sync::{Arc, Barrier};

use prefrontal_core::ask::store::AskStore;

use super::*;

const MINUTE_MS: i64 = 60 * 1000;
const START_MS: i64 = 1_000_000;

fn user_ask(store: &AlfonsoCoreStore, id: &str) {
    store
        .record(
            &serde_json::from_value(serde_json::json!({
                "requestID": id, "recipientKind": "user", "askerSessionID": "asker-session",
                "question": "Ship the staged config?", "askedAt": START_MS,
            }))
            .unwrap(),
        )
        .unwrap();
}

fn append(store: &AlfonsoCoreStore, id: &str, text: &str, at_ms: i64) -> AskContextAppend {
    store
        .append_ask_context_unless_repeated(id, text, &[], 262_144, at_ms, &CountdownClock::PLAIN)
        .unwrap()
}

/// The thread as stored, read back apart from any append reply.
fn stored_thread(store: &AlfonsoCoreStore, id: &str) -> Vec<(String, String, i64)> {
    store
        .with_conn(|conn| ask_extras_for_mutation_conn(conn, id))
        .unwrap()
        .unwrap_or_default()
        .thread
        .into_iter()
        .map(|entry| (entry.who, entry.text, entry.at_ms))
        .collect()
}

#[test]
fn identical_append_within_ten_minutes_adds_nothing_and_returns_the_existing_entry() {
    let store = crate::ask::tests::fresh_store("append-repeat-within");
    user_ask(&store, "repeat");
    let first = append(&store, "repeat", "Only production restarts.", START_MS);
    assert!(!first.duplicate_of_recent);

    let repeat = append(
        &store,
        "repeat",
        "Only production restarts.",
        START_MS + 9 * MINUTE_MS,
    );
    assert!(repeat.duplicate_of_recent);
    assert_eq!(repeat.thread, first.thread);
    assert_eq!(
        stored_thread(&store, "repeat"),
        [("agent".into(), "Only production restarts.".into(), START_MS)]
    );
}

#[test]
fn identical_append_after_ten_minutes_appends() {
    let store = crate::ask::tests::fresh_store("append-repeat-late");
    user_ask(&store, "late");
    append(&store, "late", "Only production restarts.", START_MS);
    let late = append(
        &store,
        "late",
        "Only production restarts.",
        START_MS + 10 * MINUTE_MS + 1,
    );
    assert!(!late.duplicate_of_recent);
    assert_eq!(late.thread.len(), 2);
    assert_eq!(stored_thread(&store, "late").len(), 2);
}

#[test]
fn different_text_appends() {
    let store = crate::ask::tests::fresh_store("append-repeat-text");
    user_ask(&store, "text");
    append(&store, "text", "Only production restarts.", START_MS);
    let changed = append(
        &store,
        "text",
        "Only production restarts!",
        START_MS + MINUTE_MS,
    );
    assert!(!changed.duplicate_of_recent);
    assert_eq!(
        stored_thread(&store, "text")
            .into_iter()
            .map(|(_, text, _)| text)
            .collect::<Vec<_>>(),
        ["Only production restarts.", "Only production restarts!"]
    );
}

#[test]
fn identical_text_from_another_author_appends() {
    let store = crate::ask::tests::fresh_store("append-repeat-author");
    user_ask(&store, "author");
    store
        .request_ask_clarification("author", "Production only?", START_MS)
        .unwrap();
    let reply = append(&store, "author", "Production only?", START_MS + MINUTE_MS);
    assert!(!reply.duplicate_of_recent);
    assert_eq!(
        stored_thread(&store, "author")
            .into_iter()
            .map(|(who, text, _)| (who, text))
            .collect::<Vec<_>>(),
        [
            ("user".to_string(), "Production only?".to_string()),
            ("agent".to_string(), "Production only?".to_string()),
        ]
    );
}

#[test]
fn repeat_of_the_one_reply_an_answered_ask_takes_is_not_refused() {
    let store = crate::ask::tests::fresh_store("append-repeat-answered");
    user_ask(&store, "answered");
    store
        .request_ask_clarification("answered", "Which one?", START_MS)
        .unwrap();
    store
        .persist_answer("answered", "ship", START_MS + MINUTE_MS)
        .unwrap();
    append(
        &store,
        "answered",
        "The staged one.",
        START_MS + 2 * MINUTE_MS,
    );
    let repeat = append(
        &store,
        "answered",
        "The staged one.",
        START_MS + 3 * MINUTE_MS,
    );
    assert!(repeat.duplicate_of_recent);
    assert_eq!(stored_thread(&store, "answered").len(), 2);
}

#[test]
fn a_clarification_sent_again_with_its_time_is_one_entry_and_one_wake() {
    let store = crate::ask::tests::fresh_store("clarification-repeat");
    user_ask(&store, "again");
    let ask = |text: &str, at_ms| store.request_ask_clarification("again", text, at_ms);
    let wakes = || -> i64 {
        store
            .with_conn(|conn| conn.query_row("SELECT count(*) FROM inbox_item", [], |r| r.get(0)))
            .unwrap()
    };
    let first = ask("Which one?", START_MS).unwrap();
    let filed = wakes();
    assert_eq!(ask("Which one?", START_MS).unwrap(), first);
    assert_eq!(wakes(), filed);
    // The same words at another time, or other words, are a new question.
    assert_eq!(ask("Which one?", START_MS + 1).unwrap().len(), 2);
    assert_eq!(ask("Which two?", START_MS).unwrap().len(), 3);

    store
        .persist_answer("again", "ship", START_MS + MINUTE_MS)
        .unwrap();
    assert_eq!(ask("Which one?", START_MS).unwrap().len(), 3);
    assert!(matches!(
        ask("Which one?", START_MS + 2 * MINUTE_MS),
        Err(AskWriteError::Refused(_))
    ));
}

#[test]
fn concurrent_identical_appends_store_one_entry() {
    let store = Arc::new(crate::ask::tests::fresh_store("append-repeat-concurrent"));
    user_ask(&store, "concurrent");
    let barrier = Arc::new(Barrier::new(2));
    let writers = (0..2)
        .map(|_| {
            let (store, barrier) = (Arc::clone(&store), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                append(&store, "concurrent", "Only production restarts.", START_MS)
            })
        })
        .collect::<Vec<_>>();
    let mut repeats = writers
        .into_iter()
        .map(|writer| writer.join().unwrap().duplicate_of_recent)
        .collect::<Vec<_>>();
    repeats.sort();
    assert_eq!(repeats, [false, true]);
    assert_eq!(stored_thread(&store, "concurrent").len(), 1);
}

/// The person who asked back can be away when the reply comes.
#[test]
fn a_reply_gives_the_person_the_time_that_was_left_and_at_least_a_quarter_of_an_hour() {
    let store = crate::ask::tests::fresh_store("append-resumes-countdown");
    let reply_at = START_MS + 300 * MINUTE_MS;
    // The countdown ends 60 minutes after the question, and the person asks back before that.
    for (id, asked_back_after, left) in [("early", 20, 40), ("late", 55, 15)] {
        let mut input: prefrontal_core::ask::RecordAskInput =
            serde_json::from_value(serde_json::json!({
                "requestID": id, "recipientKind": "user", "askerSessionID": "asker-session",
                "question": "Delete the old folder?", "askedAt": START_MS,
            }))
            .unwrap();
        input.silence_policy = Some(AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(START_MS + 60 * MINUTE_MS),
            effective_autonomy: 0.5,
        });
        store.record(&input).unwrap();
        let asked_back_at = START_MS + asked_back_after * MINUTE_MS;
        store
            .request_ask_clarification(id, "Which folder?", asked_back_at)
            .unwrap();
        // Another line from the person doesn't shorten what is left.
        store
            .request_ask_clarification(id, "The one in Downloads?", asked_back_at + MINUTE_MS)
            .unwrap();
        append(&store, id, "The one from last year.", reply_at);

        let deadline = store.get(id).unwrap().unwrap().silence_policy.unwrap();
        let expected = reply_at + left * MINUTE_MS;
        assert_eq!(deadline.wait_until, Some(expected), "{id}");
        assert!(store
            .proceed_elapsed_veto(id, expected - 1, None)
            .unwrap()
            .is_none());

        // More context is no reply, so the countdown goes on.
        append(&store, id, "It has 3 files.", reply_at + 5 * MINUTE_MS);
        assert!(store
            .proceed_elapsed_veto(id, expected, None)
            .unwrap()
            .is_some());
    }
}
