use super::*;

fn mixed_send() -> Value {
    json!({
        "review": "rv_t1",
        "version": SHA_1,
        "sendId": "mixed",
        "notes": [{"clientNoteId": "draft", "kind": "comment", "text": "A new note."}],
        "replies": [{"note": "n1", "text": "My follow-up reply."}],
        "states": [
            {"note": "n2", "state": "done"},
            {"note": "n3", "state": "wont_fix", "reason": "This is intentional."},
            {"note": "n2", "state": "open"}
        ],
    })
}

#[test]
fn a_bad_state_in_a_round_send_refuses_every_part() {
    let rig = Rig::new("reviews-send-atomic");
    let before = rig.op(OP_CREATE, rig.create_params("create"), T0).unwrap();
    let cursor = rig.store.review_last_event_seq("rv_t1").unwrap();
    let mut send = mixed_send();
    send["states"][1]["state"] = json!("unexpected");
    let error = rig.op(OP_ROUND, send, T0 + 1).unwrap_err();
    assert_eq!(error.code, "invalid_state");
    assert_eq!(error.detail, Some(json!({"part": "states", "index": 1})));
    assert_eq!(
        rig.op(OP_GET, json!({"review": "rv_t1"}), T0 + 1).unwrap(),
        before["review"]
    );
    assert_eq!(rig.store.review_last_event_seq("rv_t1").unwrap(), cursor);
    assert_eq!(rig.review_items("head-a").len(), 1);

    let corrected = rig.op(OP_ROUND, mixed_send(), T0 + 2).unwrap();
    assert_eq!(corrected["round"], 2);
    assert_eq!(corrected["clientNoteIds"], json!({"draft": "n4"}));
    assert_eq!(corrected["replies"], json!([{"note": "n1", "reply": "r1"}]));
}

#[test]
fn a_mixed_round_send_wakes_the_agent_once_with_every_part() {
    let rig = Rig::new("reviews-send-wake");
    rig.op(OP_CREATE, rig.create_params("create"), T0).unwrap();
    rig.op(OP_ROUND, mixed_send(), T0 + 1).unwrap();
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 2, "one wake for create and one for the send");
    assert_eq!(
        items[1].notice.attention,
        cortexkit_role_agent_inbox::post::Attention::Wake
    );
    let message = rig.rendered(&items[1]);
    let note = message.find("A new note.").expect("new note in wake");
    let reply = message
        .find("The user replied on note n1 of review rv_t1")
        .expect("reply target in wake");
    let reply_text = message
        .find("My follow-up reply.")
        .expect("reply text in wake");
    let done = message
        .find("marked note n2 of review rv_t1 done")
        .expect("done in wake");
    let reason = message
        .find("This is intentional.")
        .expect("reason in wake");
    let reopened = message.find("reopened note n2").expect("reopen in wake");
    assert!(
        note < reply
            && reply < reply_text
            && reply_text < done
            && done < reason
            && reason < reopened
    );
}

#[test]
fn a_thread_only_round_send_keeps_the_version_and_replays_its_receipts() {
    let rig = Rig::new("reviews-send-thread-only");
    let before = rig.op(OP_CREATE, rig.create_params("create"), T0).unwrap();
    let send = json!({
        "review": "rv_t1",
        "sendId": "thread-only",
        "replies": [{"note": "n2", "text": "A reply."}, {"note": "n1", "text": "Another reply."}],
        "states": [{"note": "n1", "state": "done"}],
    });
    let sent = rig.op(OP_ROUND, send.clone(), T0 + 1).unwrap();
    assert!(sent["round"].is_null());
    assert_eq!(sent["review"]["rounds"], before["review"]["rounds"]);
    assert_eq!(sent["review"]["subject"], before["review"]["subject"]);
    assert_eq!(sent["noteIds"], json!([]));
    assert_eq!(
        sent["replies"],
        json!([{"note": "n2", "reply": "r1"}, {"note": "n1", "reply": "r2"}])
    );
    assert_eq!(sent["states"], json!([{"note": "n1", "state": "done"}]));

    rig.op(
        OP_SET_STATE,
        json!({"review": "rv_t1", "note": "n1", "state": "open", "sendId": "later"}),
        T0 + 2,
    )
    .unwrap();
    let cursor = rig.store.review_last_event_seq("rv_t1").unwrap();
    let repeated = rig.op(OP_ROUND, send.clone(), T0 + DAY).unwrap();
    assert_eq!(repeated["replayed"], true);
    assert_eq!(repeated["review"]["notes"][0]["state"], "open");
    assert_eq!(repeated["replies"], sent["replies"]);
    assert_eq!(repeated["states"], sent["states"]);
    assert_eq!(rig.store.review_last_event_seq("rv_t1").unwrap(), cursor);
    assert_eq!(rig.review_items("head-a").len(), 3);

    let mut changed_reply = send.clone();
    changed_reply["replies"][0]["text"] = json!("Edited reply.");
    let mut changed_state = send;
    changed_state["states"][0]["state"] = json!("open");
    for changed in [changed_reply, changed_state] {
        assert_eq!(
            rig.op(OP_ROUND, changed, T0 + DAY).unwrap_err().code,
            "send_id_conflict"
        );
    }
}

#[test]
fn a_round_send_refuses_a_state_for_a_note_in_another_review() {
    let rig = Rig::new("reviews-send-other-review");
    let before = rig.op(OP_CREATE, rig.create_params("create"), T0).unwrap();
    let mut other = rig.create_params("other");
    other["notes"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind": "comment", "text": "A different review's n4."}));
    dispatch_with_id(OP_CREATE, &other, &rig.store, T0, || "rv_other".into()).unwrap();
    let mut send = mixed_send();
    send["states"][2]["note"] = json!("n4");
    let error = rig.op(OP_ROUND, send, T0 + 1).unwrap_err();
    assert_eq!(error.code, "note_not_found");
    assert_eq!(error.detail, Some(json!({"part": "states", "index": 2})));
    assert_eq!(
        rig.op(OP_GET, json!({"review": "rv_t1"}), T0 + 1).unwrap(),
        before["review"]
    );
    assert_eq!(rig.review_items("head-a").len(), 2);
}

#[test]
fn a_too_large_note_names_its_index_without_changing_message_or_other_refusals() {
    let rig = Rig::new("reviews-send-too-large");
    let before = rig.op(OP_CREATE, rig.create_params("create"), T0).unwrap();
    let cursor = rig.store.review_last_event_seq("rv_t1").unwrap();

    let round = json!({
        "review": "rv_t1",
        "version": SHA_2,
        "sendId": "too-large-note",
        "notes": [
            {"clientNoteId": "c4", "kind": "comment", "text": "First note is fine."},
            {"clientNoteId": "c5", "kind": "comment", "text": "x".repeat(caps::NOTE_TEXT + 1)},
            {"clientNoteId": "c6", "kind": "comment", "text": "Third note is fine too."},
        ],
    });
    let error = rig.op(OP_ROUND, round.clone(), T0 + 1).unwrap_err();
    assert_eq!(error.code, "too_large");
    assert_eq!(
        error.detail,
        Some(json!({"field": "text", "limit": caps::NOTE_TEXT, "part": "notes", "index": 1}))
    );
    assert_eq!(
        error.message,
        format!(
            "text is {} bytes; the limit is {} bytes. Nothing was saved.",
            caps::NOTE_TEXT + 1,
            caps::NOTE_TEXT
        )
    );
    assert_eq!(
        rig.op(OP_GET, json!({"review": "rv_t1"}), T0 + 1).unwrap(),
        before["review"]
    );
    assert_eq!(rig.store.review_last_event_seq("rv_t1").unwrap(), cursor);
    assert_eq!(rig.review_items("head-a").len(), 1);

    // A send that also carries thread edits already prefixed the message.
    let mut mixed = round.clone();
    mixed["sendId"] = json!("mixed-too-large");
    mixed["states"] = json!([{"note": "n1", "state": "done"}]);
    let mixed_error = rig.op(OP_ROUND, mixed, T0 + 2).unwrap_err();
    assert_eq!(mixed_error.detail, error.detail);
    assert_eq!(mixed_error.message, format!("notes[1]: {}", error.message));

    // A reply to one note is not one note of several and keeps `{field, limit}`.
    let respond = rig
        .op(
            OP_RESPOND,
            json!({"review": "rv_t1", "note": "n1", "text": "y".repeat(caps::REPLY + 1),
                   "sendId": "too-large-reply"}),
            T0 + 3,
        )
        .unwrap_err();
    assert_eq!(
        respond.detail,
        Some(json!({"field": "text", "limit": caps::REPLY}))
    );
}
