use super::*;
use crate::reviews::{RespondInput, ReviewParty, RoundInput, SetStateInput};

fn fixture() -> AlfonsoCoreStore {
    let store = crate::app_read_pages_tests::migrated_store();
    store.with_conn(|conn| conn.execute_batch(
        "BEGIN;
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
             VALUES ('question','user','session','Proceed?',1000);
         INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms)
             VALUES ('report','head','user','artifact','{\"ask\":\"question\",\"artifact\":\"art_original\",\"askRevision\":1}',1001,1001);
         INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms)
             VALUES ('report',1,'version-1','user',1001);
         INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,created_at_ms)
             VALUES ('report','n1',1,1,'user','comment','Could it be shorter?',1001);
         COMMIT;"
    )).unwrap();
    store
}

fn reply(store: &AlfonsoCoreStore, at: i64, author: ReviewParty) -> bool {
    store
        .review_respond(&RespondInput {
            review_id: "report".into(),
            note_id: "n1".into(),
            author,
            text: "Yes.".into(),
            send: None,
            notify_agent: false,
            now: at,
        })
        .unwrap()
        .unwrap()
        .legacy_reply_push
}

fn take(store: &AlfonsoCoreStore, now: i64) -> Option<i64> {
    let pending = store.next_ask_review_news().unwrap().unwrap();
    store
        .finish_ask_review_news(&pending, now, Some(("head", "desktop")))
        .unwrap()
}

#[test]
fn ask_review_news_debounces_four_replies_and_caps_a_busy_burst() {
    let store = fixture();
    for at in [10_000, 25_000, 38_000, 53_000] {
        assert!(!reply(&store, at, ReviewParty::agent("head")));
    }
    assert_eq!(
        store.next_ask_review_news().unwrap().unwrap().due_ms,
        73_000
    );
    assert_eq!(take(&store, 72_999), None);
    assert_eq!(take(&store, 73_000), Some(1));
    assert!(store.next_ask_review_news().unwrap().is_none());

    for at in (100_000..220_000).step_by(15_000) {
        assert!(!reply(&store, at, ReviewParty::agent("head")));
    }
    assert_eq!(
        store.next_ask_review_news().unwrap().unwrap().due_ms,
        220_000
    );
    assert_eq!(take(&store, 220_000), Some(2));
}

#[test]
fn ask_review_news_counts_fonso_round_versions_and_actual_state_changes() {
    use prefrontal_core::ask::store::AskStore;
    let store = fixture();
    let ask = store.get("question").unwrap().unwrap();
    let user = ReviewParty::user();
    let agent = ReviewParty::agent("head");
    let round = |version: &str, sender: ReviewParty, now: i64| {
        store
            .review_round(&RoundInput {
                review_id: "report".into(),
                version: version.into(),
                sender,
                subject: json!({"ask":"question","artifact":"art_original","askRevision":1}),
                snapshot: None,
                notes: vec![],
                send: None,
                notify_agent: false,
                now,
            })
            .unwrap()
            .unwrap();
    };
    let state = |state: &str, by: ReviewParty, now: i64| {
        store
            .review_set_state(&SetStateInput {
                review_id: "report".into(),
                note_id: "n1".into(),
                by,
                state: state.into(),
                reason: None,
                send: None,
                notify_agent: false,
                now,
            })
            .unwrap()
            .unwrap();
    };
    reply(&store, 1200, user.clone());
    state("done", user.clone(), 1300);
    round("version-1", user, 1400);
    state("done", agent.clone(), 1500);
    assert!(store.next_ask_review_news().unwrap().is_none());
    assert!(store.ask_wire_projection(&ask).unwrap()["reviews"][0]
        .get("lastRoundAtMs")
        .is_none());

    state("open", agent.clone(), 2000);
    assert!(store.next_ask_review_news().unwrap().unwrap().replied());
    assert_eq!(take(&store, 22_000), Some(1));
    round("version-1", agent.clone(), 23_000);
    let news = store.next_ask_review_news().unwrap().unwrap();
    assert!(news.replied() && !news.changed());
    assert_eq!(take(&store, 43_000), Some(2));
    round("version-2", agent, 44_000);
    let news = store.next_ask_review_news().unwrap().unwrap();
    assert!(!news.replied() && news.changed());
    assert_eq!(take(&store, 64_000), Some(3));
    assert_eq!(
        store.ask_wire_projection(&ask).unwrap()["reviews"][0]["lastRoundAtMs"],
        44_000
    );
}

#[test]
fn ask_review_news_early_document_changes_need_person_activity() {
    let store = fixture();
    store
        .with_conn(|conn| conn.execute_batch("DELETE FROM review_note WHERE review_id='report';"))
        .unwrap();
    let document_changed = |at| {
        store
            .with_conn(|conn| attachment_changed_in(conn, "question", at))
            .unwrap()
    };
    document_changed(10_000);
    assert_eq!(take(&store, 30_000), None);
    assert!(store.next_ask_review_news().unwrap().is_none());
    document_changed(40_000);
    store.with_conn(|conn| conn.execute_batch(
        "UPDATE ask_requests SET thread_json='[{\"who\":\"user\",\"text\":\"A clarification\",\"atMs\":41000}]'
         WHERE request_id='question';"
    )).unwrap();
    assert_eq!(take(&store, 60_000), Some(1));
    store
        .with_conn(|conn| conn.execute_batch("UPDATE ask_requests SET thread_json=NULL;"))
        .unwrap();
    document_changed(600_000);
    assert_eq!(take(&store, 620_000), Some(2));
}

#[test]
fn ask_review_news_closure_clears_the_burst_and_later_replies_keep_their_legacy_route() {
    let store = fixture();
    assert!(!reply(&store, 2000, ReviewParty::agent("head")));
    let former = store.next_ask_review_news().unwrap().unwrap();
    store
        .with_conn(|conn| conn.execute_batch("UPDATE ask_requests SET answered_at=5000;"))
        .unwrap();
    assert!(store.next_ask_review_news().unwrap().is_none());
    assert_eq!(
        store
            .finish_ask_review_news(&former, 22_000, Some(("head", "phone")))
            .unwrap(),
        None
    );
    assert!(reply(&store, 23_000, ReviewParty::agent("head")));
    store
        .with_conn(|conn| conn.execute_batch("UPDATE review SET subject_json='{}';"))
        .unwrap();
    assert!(reply(&store, 24_000, ReviewParty::agent("head")));
    assert!(store.next_ask_review_news().unwrap().is_none());
}

#[test]
fn ask_review_news_low_nonblocking_does_not_consume_a_notice_sequence() {
    let store = fixture();
    store
        .with_conn(|conn| conn.execute_batch("UPDATE ask_requests SET urgency='low';"))
        .unwrap();
    reply(&store, 2000, ReviewParty::agent("head"));
    assert_eq!(take(&store, 22_000), None);
    assert!(store.next_ask_review_news().unwrap().is_none());
    store
        .with_conn(|conn| conn.execute_batch("UPDATE ask_requests SET blocking=1;"))
        .unwrap();
    reply(&store, 23_000, ReviewParty::agent("head"));
    assert_eq!(take(&store, 43_000), Some(1));
}
