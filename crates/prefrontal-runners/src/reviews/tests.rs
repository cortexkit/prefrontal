//! Reviews through the real handlers: the `review.*` app operations
//! ([`dispatch_with_id`]), the agent's `review` tool ([`tool::call`]) and the
//! inbox rendering core delivers with.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use prefrontal_core_store::inbox::InboxItem;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

use super::tool::{ReviewToolRoute, ToolOutcome};
use super::*;
use crate::inbox::family_a::CoreTemplates;
use crate::inbox::render::{render_item, RenderMode};

mod round_send;

/// 2023-11-14: far enough in the past that a store-side time window, if one
/// were ever added, would no longer match a send made then.
pub const T0: i64 = 1_700_000_000_000;
const DAY: i64 = 24 * 60 * 60 * 1000;
pub const SHA_1: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub const SHA_2: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

pub struct Rig {
    pub dir: ScratchDir,
    pub store: Arc<AlfonsoCoreStore>,
}

impl Rig {
    pub fn new(label: &str) -> Self {
        let dir = ScratchDir::new(label);
        let store = open_migrated_for_tests(&dev_descriptor(
            label,
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head-a", "opencode", "ses-a")
            .unwrap();
        store
            .register_inbox_test_head("head-b", "opencode", "ses-b")
            .unwrap();
        Self {
            dir,
            store: Arc::new(store),
        }
    }

    pub fn op(&self, method: &str, params: Value, now: i64) -> Result<Value, ReviewError> {
        dispatch_with_id(method, &params, &self.store, now, || "rv_t1".to_string())
    }

    pub fn tool(
        &self,
        session: &str,
        arguments: Value,
        now: i64,
    ) -> Result<ToolOutcome, ReviewError> {
        self.keyed_tool(session, None, arguments, now)
    }

    /// The tool call under the key its runner gave it.
    pub fn keyed_tool(
        &self,
        session: &str,
        call_key: Option<&str>,
        arguments: Value,
        now: i64,
    ) -> Result<ToolOutcome, ReviewError> {
        let directory = self.dir.path().to_string_lossy().into_owned();
        tool::call(
            &self.store,
            &ReviewToolRoute {
                session,
                directory: &directory,
                project_id: None,
                worker_route: false,
                call_key,
            },
            &arguments,
            now,
            || "rv_req1".to_string(),
        )
    }

    pub fn tool_value(&self, session: &str, arguments: Value, now: i64) -> Value {
        match self.tool(session, arguments, now).unwrap() {
            ToolOutcome::Done { value, .. } => value,
            other => panic!("expected a result, got {other:?}"),
        }
    }

    /// The review items waiting for `agent`, oldest first.
    pub fn review_items(&self, agent: &str) -> Vec<InboxItem> {
        self.store
            .inbox_listing(agent, T0)
            .unwrap()
            .entries
            .into_iter()
            .map(|entry| entry.item)
            .filter(|item| item.family == prefrontal_core_store::reviews::REVIEW_FAMILY)
            .collect()
    }

    /// What delivering `item` shows the agent, inside the inbox envelope.
    pub fn rendered(&self, item: &InboxItem) -> String {
        render_item(
            item,
            None,
            RenderMode::Idle,
            &CoreTemplates::new(Arc::clone(&self.store)),
        )
        .unwrap()
    }

    pub fn plan_path(&self) -> String {
        self.dir.join("plan.md").to_string_lossy().into_owned()
    }

    pub fn create_params(&self, send_id: &str) -> Value {
        json!({
            "agent": "head-a",
            "sendId": send_id,
            "subject": {"kind": "file", "path": self.plan_path(), "sha256": SHA_1},
            "notes": three_notes(),
        })
    }
}

/// One note of each kind the user writes: a comment on the whole document,
/// a question on a range of lines, and a change on one line.
pub fn three_notes() -> Value {
    json!([
        {"clientNoteId": "c1", "kind": "comment", "text": "Good overview."},
        {"clientNoteId": "c2", "kind": "question", "text": "Why three?",
         "anchor": {"exact": "three phases", "prefix": "in ", "suffix": ".", "start": 10, "end": 22,
                    "startLine": 3, "endLine": 5}},
        {"clientNoteId": "c3", "kind": "change", "replacement": "the",
         "anchor": {"exact": "teh", "prefix": "", "suffix": "", "start": 30, "end": 33,
                    "startLine": 7, "endLine": 7}},
    ])
}

/// The round message the three notes make, exactly as the agent reads it.
pub fn three_note_message(review: &str, path: &str) -> String {
    format!(
        "Review {review} of [plan.md]({path}) (version aaaaaaaaaaaa, 3 notes)\n\n\
         [n1] Comment on the whole document:\nGood overview.\n\n\
         [n2] Question on lines 3–5: \"three phases\"\nWhy three?\n\n\
         [n3] Change on line 7: \"teh\"\nReplace with: \"the\"\n\n\
         This session has no review tool yet, so you can't reply to these notes here. Act on them, then tell the user in chat what you changed."
    )
}

#[test]
fn a_new_review_maps_each_client_note_and_sends_the_round_message() {
    let rig = Rig::new("reviews-create");
    let reply = rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    assert_eq!(
        reply["clientNoteIds"],
        json!({"c1": "n1", "c2": "n2", "c3": "n3"})
    );
    assert_eq!(reply["round"], 1);
    assert_eq!(reply["review"]["id"], "rv_t1");
    assert_eq!(reply["review"]["notes"][1]["anchor"]["prefix"], "in ");
    assert_eq!(reply["review"]["rounds"][0]["version"], SHA_1);
    // The reply is the review as review.get serves it.
    let got = rig.op(OP_GET, json!({"review": "rv_t1"}), T0).unwrap();
    assert_eq!(reply["review"], got);
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 1);
    assert!(rig
        .rendered(&items[0])
        .contains(&three_note_message("rv_t1", &rig.plan_path())));
}

#[test]
fn a_round_of_three_notes_wakes_the_agent_once() {
    let rig = Rig::new("reviews-one-wake");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 1, "one wake per round, not one per note");
    assert_eq!(items[0].notice.idempotency_key, "review:rv_t1:round:1");
}

#[test]
fn plugin_channel_head_round_wake_does_not_offer_the_review_tool() {
    for harness in ["opencode", "pi"] {
        let rig = Rig::new(&format!("reviews-plugin-wake-{harness}"));
        rig.store
            .register_inbox_test_head("head-a", harness, "ses-a")
            .unwrap();
        rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
        let items = rig.review_items("head-a");
        assert_eq!(items.len(), 1);
        let wake = rig.rendered(&items[0]);
        assert!(
            wake.contains("This session has no review tool yet, so you can't reply to these notes here. Act on them, then tell the user in chat what you changed."),
            "{harness} wake: {wake}"
        );
        assert!(!wake.contains("review(action="), "{harness} wake: {wake}");
    }
}

#[test]
fn tool_capable_head_round_wake_keeps_the_review_tool_instruction() {
    let rig = Rig::new("reviews-runner-wake");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    // Adoption onto a runner after the phone sent the round must be reflected
    // when the wake is rendered, rather than freezing the plugin's advice.
    rig.store
        .register_inbox_test_head("head-a", "broca", "ses-a")
        .unwrap();
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 1);
    let wake = rig.rendered(&items[0]);
    assert!(wake.contains("Answer each note with review(action=\"reply\", review=\"rv_t1\", note=\"<note id>\", text=\"…\")."), "{wake}");
    assert!(
        !wake.contains("This session has no review tool yet"),
        "{wake}"
    );
}

#[test]
fn unresolved_head_round_wake_keeps_the_review_tool_instruction() {
    let rig = Rig::new("reviews-unknown-wake");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    mark_head_in_transit(&rig.store, "head-a");
    let wake = rig.rendered(&rig.review_items("head-a")[0]);
    assert!(wake.contains("Answer each note with review(action=\"reply\", review=\"rv_t1\", note=\"<note id>\", text=\"…\")."), "{wake}");
}

fn mark_head_in_transit(store: &AlfonsoCoreStore, agent: &str) {
    store
        .with_board_write_for_test(|conn| {
            assert_eq!(
                conn.execute(
                    "UPDATE agent_residence SET residence_state='migrating' WHERE agent_id=?1",
                    [agent]
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn unresolved_channel_logging_is_once_per_review() {
    assert!(log_unresolved_channel_once("rv_log_once_a", "head-a"));
    assert!(!log_unresolved_channel_once("rv_log_once_a", "head-a"));
    assert!(log_unresolved_channel_once("rv_log_once_b", "head-a"));
}

#[test]
fn a_repeated_send_id_returns_the_first_review_with_no_time_window() {
    let rig = Rig::new("reviews-send-id");
    let first = rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    // The reply was lost; the app sends the same request again, much later.
    let again = dispatch_with_id(
        OP_CREATE,
        &rig.create_params("s1"),
        &rig.store,
        T0 + 30 * DAY,
        || "rv_other".to_string(),
    )
    .unwrap();
    assert_eq!(again["review"]["id"], "rv_t1");
    assert_eq!(again["clientNoteIds"], first["clientNoteIds"]);
    assert_eq!(again["replayed"], true);
    assert_eq!(rig.store.review_get("rv_other").unwrap(), None);
    assert_eq!(
        rig.review_items("head-a").len(),
        1,
        "a repeat sends nothing twice"
    );
    // The same sendId with different content is refused, and writes nothing.
    let mut changed = rig.create_params("s1");
    changed["notes"][0]["text"] = json!("Different.");
    let refused = rig.op(OP_CREATE, changed, T0 + DAY).unwrap_err();
    assert_eq!(refused.code, "send_id_conflict");
    assert_eq!(
        rig.store.review_get("rv_t1").unwrap().unwrap().notes.len(),
        3
    );
}

#[test]
fn an_agent_reply_joins_the_note_thread_and_reaches_the_apps() {
    let rig = Rig::new("reviews-agent-reply");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let value = rig.tool_value(
        "ses-a",
        json!({"action": "reply", "review": "rv_t1", "note": "n2", "text": "Three is the minimum."}),
        T0 + 1,
    );
    assert_eq!(value["note"]["replies"][0]["text"], "Three is the minimum.");
    assert_eq!(
        value["note"]["replies"][0]["author"],
        json!({"kind": "agent", "id": "head-a"})
    );
    // A reply to a reply joins the same thread.
    rig.op(
        OP_RESPOND,
        json!({"review": "rv_t1", "note": "n2", "text": "Fine.", "sendId": "s2"}),
        T0 + 2,
    )
    .unwrap();
    let review = rig.store.review_get("rv_t1").unwrap().unwrap();
    let thread: Vec<_> = review.notes[1]
        .replies
        .iter()
        .map(|r| r.text.clone())
        .collect();
    assert_eq!(thread, ["Three is the minimum.", "Fine."]);
    // The apps see the agent's reply on the watch, resuming from the cursor
    // of the opening round, which is this review's first event; the watch
    // hands back the reply's own position so the next read starts after it.
    let opening = rig
        .op(
            OP_WATCH,
            json!({"review": "rv_t1", "cursor": "rv_t1:1"}),
            T0,
        )
        .unwrap();
    assert_eq!(opening["events"][0]["kind"], "reply");
    assert_eq!(opening["events"][0]["body"]["author"]["kind"], "agent");
    let caught_up = rig
        .op(
            OP_WATCH,
            json!({"review": "rv_t1", "cursor": opening["cursor"]}),
            T0,
        )
        .unwrap();
    assert!(caught_up["events"].as_array().unwrap().is_empty());
    assert_eq!(caught_up["cursor"], opening["cursor"]);
    // The agent's own reply never wakes it; the user's reply does, once.
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 2);
    assert!(rig.rendered(&items[1]).contains(&format!(
        "The user replied on note n2 of review rv_t1 (plan.md):\nFine."
    )));
}

#[test]
fn a_repeated_reply_call_neither_replies_twice_nor_closes_a_reopened_note() {
    let rig = Rig::new("reviews-repeated-reply");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let arguments = json!({"action": "reply", "review": "rv_t1", "note": "n1",
        "text": "Fixed it.", "state": "done"});
    let push = |outcome: ToolOutcome| match outcome {
        ToolOutcome::Done { push_review, .. } => push_review,
        other => panic!("expected a result, got {other:?}"),
    };
    let call = |key: &str, now: i64| {
        rig.keyed_tool("ses-a", Some(key), arguments.clone(), now)
            .unwrap()
    };
    assert_eq!(push(call("call-1", T0 + 1)).as_deref(), Some("rv_t1"));
    rig.op(
        OP_SET_STATE,
        json!({"sendId": "reopen", "review": "rv_t1", "note": "n1", "state": "open"}),
        T0 + 2,
    )
    .unwrap();

    assert_eq!(push(call("call-1", T0 + DAY)), None);
    let note = || rig.store.review_get("rv_t1").unwrap().unwrap().notes[0].clone();
    assert_eq!(note().replies.len(), 1);
    assert_eq!(note().state, "open");

    // The same words in a new call are a new reply.
    assert_eq!(push(call("call-2", T0 + DAY + 1)).as_deref(), Some("rv_t1"));
    assert_eq!(note().replies.len(), 2);
    assert_eq!(note().state, "done");
}

#[test]
fn a_repeated_round_call_adds_one_round() {
    let rig = Rig::new("reviews-repeated-round");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    for now in [T0 + 1, T0 + 2] {
        let outcome = rig
            .keyed_tool(
                "ses-a",
                Some("call-1"),
                json!({"action": "round", "review": "rv_t1", "version": SHA_2}),
                now,
            )
            .unwrap();
        let ToolOutcome::Done { value, .. } = outcome else {
            panic!("expected a result, got {outcome:?}");
        };
        assert_eq!(value, json!({"review": "rv_t1", "round": 2}));
    }
    let view = rig.op(OP_GET, json!({"review": "rv_t1"}), T0 + 3).unwrap();
    assert_eq!(view["rounds"].as_array().unwrap().len(), 2);
    // The runner's key is not an app's sendId.
    assert_eq!(view["rounds"][1]["sendId"], Value::Null);
}

#[test]
fn a_state_set_and_cleared_reaches_the_agent_each_time() {
    let rig = Rig::new("reviews-state");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let missing = rig
        .op(
            OP_SET_STATE,
            json!({"review": "rv_t1", "note": "n3", "state": "wont_fix", "sendId": "s2"}),
            T0,
        )
        .unwrap_err();
    assert_eq!(missing.code, "reason_required");
    let set = rig
        .op(
            OP_SET_STATE,
            json!({"review": "rv_t1", "note": "n3", "state": "wont_fix", "reason": "Kept on purpose.", "sendId": "s3"}),
            T0 + 1,
        )
        .unwrap();
    assert_eq!(set["note"]["state"], "wont_fix");
    assert_eq!(set["note"]["reason"], "Kept on purpose.");
    let cleared = rig
        .op(
            OP_SET_STATE,
            json!({"review": "rv_t1", "note": "n3", "state": "open", "sendId": "s4"}),
            T0 + 2,
        )
        .unwrap();
    assert_eq!(cleared["note"]["state"], "open");
    assert_eq!(cleared["note"]["reason"], Value::Null);
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 3);
    assert!(rig
        .rendered(&items[1])
        .contains("The user marked note n3 of review rv_t1 won't fix: Kept on purpose."));
    assert!(rig
        .rendered(&items[2])
        .contains("The user reopened note n3 of review rv_t1."));
    // Either side can change it again; the newest change wins.
    rig.tool_value(
        "ses-a",
        json!({"action": "reply", "review": "rv_t1", "note": "n3", "state": "done"}),
        T0 + 3,
    );
    let note = &rig.store.review_get("rv_t1").unwrap().unwrap().notes[2];
    assert_eq!(note.state, "done");
    assert_eq!(note.state_by.as_ref().unwrap().kind, "agent");
}

#[test]
fn a_second_round_carries_the_new_sha256() {
    let rig = Rig::new("reviews-second-round");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    // The agent made a new version...
    let round = rig.tool_value(
        "ses-a",
        json!({"action": "round", "review": "rv_t1", "version": SHA_2}),
        T0 + 1,
    );
    assert_eq!(round["round"], 2);
    // ...and the user's next notes are on it.
    let reply = rig
        .op(
            OP_ROUND,
            json!({"review": "rv_t1", "version": SHA_2, "sendId": "s2",
                   "notes": [{"clientNoteId": "c9", "kind": "comment", "text": "Better."}]}),
            T0 + 2,
        )
        .unwrap();
    assert_eq!(reply["round"], 3);
    assert_eq!(reply["clientNoteIds"], json!({"c9": "n4"}));
    assert_eq!(reply["review"]["subject"]["sha256"], SHA_2);
    let items = rig.review_items("head-a");
    assert_eq!(items.len(), 2, "the agent's own round does not wake it");
    assert!(rig.rendered(&items[1]).contains(&format!(
        "Review rv_t1 of [plan.md]({}) (version bbbbbbbbbbbb, 1 notes)\n\n[n4] Comment on the whole document:\nBetter.",
        rig.plan_path()
    )));
}

#[test]
fn the_tool_accepts_the_review_ask_id_for_the_review() {
    let rig = Rig::new("reviews-ask-id");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let read = rig.tool_value(
        "ses-a",
        json!({"action": "read", "review": "ask_rv_t1"}),
        T0,
    );
    assert_eq!(read["id"], "rv_t1");
    let round = rig.tool_value(
        "ses-a",
        json!({"action": "round", "review": "ask_rv_t1", "version": SHA_2}),
        T0 + 1,
    );
    assert_eq!(round, json!({"review": "rv_t1", "round": 2}));
    // Only the ask prefix of a review id is stripped; other ids are taken as given.
    let refused = rig
        .tool("ses-a", json!({"action": "read", "review": "ask_t1"}), T0)
        .unwrap_err();
    assert_eq!(refused.code, "review_not_found");
}

#[test]
fn a_head_not_party_to_a_review_reads_and_changes_nothing() {
    let rig = Rig::new("reviews-not-party");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    for arguments in [
        json!({"action": "read", "review": "rv_t1"}),
        json!({"action": "reply", "review": "rv_t1", "note": "n1", "text": "Mine now."}),
        json!({"action": "round", "review": "rv_t1", "version": SHA_2}),
    ] {
        let refused = rig.tool("ses-b", arguments.clone(), T0).unwrap_err();
        assert_eq!(refused.code, "not_party", "{arguments}");
        assert_eq!(
            refused.message,
            "You aren't part of review rv_t1, so nothing was read or changed."
        );
    }
    let review = rig.store.review_get("rv_t1").unwrap().unwrap();
    assert_eq!(review.rounds.len(), 1);
    assert!(review.notes.iter().all(|note| note.replies.is_empty()));
    // The party head reads it, open notes first.
    rig.tool_value(
        "ses-a",
        json!({"action": "reply", "review": "rv_t1", "note": "n1", "state": "done"}),
        T0,
    );
    let read = rig.tool_value("ses-a", json!({"action": "read", "review": "rv_t1"}), T0);
    let order: Vec<_> = read["notes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].clone())
        .collect();
    assert_eq!(order, [json!("n2"), json!("n3"), json!("n1")]);
}

#[test]
fn an_over_cap_field_is_refused_whole_and_never_cut() {
    let rig = Rig::new("reviews-caps");
    let mut params = rig.create_params("s1");
    params["notes"][0]["text"] = json!("x".repeat(caps::NOTE_TEXT + 1));
    let refused = rig.op(OP_CREATE, params, T0).unwrap_err();
    assert_eq!(refused.code, "too_large");
    assert_eq!(
        refused.detail,
        Some(json!({"field": "text", "limit": 8192, "part": "notes", "index": 0}))
    );
    assert_eq!(
        refused.message,
        "text is 8193 bytes; the limit is 8192 bytes. Nothing was saved."
    );
    assert_eq!(
        rig.store.review_get("rv_t1").unwrap(),
        None,
        "nothing was saved"
    );
    // Each cap, at its limit, is accepted whole.
    let mut params = rig.create_params("s2");
    params["notes"][0]["text"] = json!("y".repeat(caps::NOTE_TEXT));
    rig.op(OP_CREATE, params, T0).unwrap();
    let stored = rig.store.review_get("rv_t1").unwrap().unwrap();
    assert_eq!(stored.notes[0].text.len(), caps::NOTE_TEXT);
    for (field, mutate, limit) in [
        ("exact", json!({"exact": "e".repeat(4097)}), 4096),
        ("prefix", json!({"prefix": "p".repeat(257)}), 256),
        ("suffix", json!({"suffix": "s".repeat(257)}), 256),
    ] {
        let mut params = rig.create_params("s3");
        let anchor = params["notes"][1]["anchor"].as_object_mut().unwrap();
        anchor.extend(mutate.as_object().unwrap().clone());
        let refused = rig.op(OP_CREATE, params, T0).unwrap_err();
        assert_eq!(
            refused.detail,
            Some(json!({"field": field, "limit": limit, "part": "notes", "index": 1}))
        );
    }
    let mut params = rig.create_params("s4");
    params["notes"][2]["replacement"] = json!("r".repeat(caps::REPLACEMENT + 1));
    assert_eq!(
        rig.op(OP_CREATE, params, T0).unwrap_err().detail,
        Some(json!({"field": "replacement", "limit": 16384, "part": "notes", "index": 2}))
    );
    let mut params = rig.create_params("s5");
    params["notes"] = json!(vec![json!({"kind": "comment", "text": "x"}); 101]);
    assert_eq!(
        rig.op(OP_CREATE, params, T0).unwrap_err().detail,
        Some(json!({"field": "notes", "limit": 100}))
    );
}

#[test]
fn list_by_path_matches_every_version_newest_first() {
    let rig = Rig::new("reviews-list");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let mut second = rig.create_params("s2");
    second["subject"]["sha256"] = json!(SHA_2);
    dispatch_with_id(OP_CREATE, &second, &rig.store, T0 + 1, || "rv_t2".into()).unwrap();
    let mut elsewhere = rig.create_params("s3");
    elsewhere["subject"]["path"] = json!(prefrontal_test_support::test_absolute_path!(
        "/somewhere/else.md"
    ));
    dispatch_with_id(OP_CREATE, &elsewhere, &rig.store, T0 + 2, || "rv_t3".into()).unwrap();
    let listed = rig
        .op(
            OP_LIST,
            json!({"subject": {"kind": "file", "path": rig.plan_path()}}),
            T0,
        )
        .unwrap();
    let ids: Vec<_> = listed["reviews"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].clone())
        .collect();
    assert_eq!(ids, [json!("rv_t2"), json!("rv_t1")]);
    for note in ["n1", "n2", "n3"] {
        rig.op(
            OP_SET_STATE,
            json!({"review": "rv_t1", "note": note, "state": "done", "sendId": format!("d{note}")}),
            T0,
        )
        .unwrap();
    }
    let open = rig
        .op(
            OP_LIST,
            json!({"subject": {"kind": "file", "path": rig.plan_path()}, "open": true}),
            T0,
        )
        .unwrap();
    assert_eq!(open["reviews"].as_array().unwrap().len(), 1);
    assert_eq!(open["reviews"][0]["id"], "rv_t2");
}

#[test]
fn the_tool_refuses_with_its_codes_and_words() {
    let rig = Rig::new("reviews-refusals");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let refusal = |arguments: Value| {
        let error = rig.tool("ses-a", arguments, T0).unwrap_err();
        (error.code, error.message)
    };
    assert_eq!(
        refusal(json!({"action": "read", "review": "rv_none"})),
        ("review_not_found", "No review rv_none exists.".into())
    );
    assert_eq!(
        refusal(json!({"action": "reply", "review": "rv_t1", "note": "n9", "text": "?"})),
        ("note_not_found", "Review rv_t1 has no note n9.".into())
    );
    assert_eq!(
        refusal(json!({"action": "reply", "review": "rv_t1", "note": "n1", "state": "wont_fix"})),
        ("reason_required", text::REASON_REQUIRED.into())
    );
    assert_eq!(
        refusal(json!({"action": "reply", "review": "rv_t1", "note": "n1", "state": "closed"})),
        ("invalid_state", text::INVALID_STATE.into())
    );
    assert_eq!(
        refusal(
            json!({"action": "reply", "review": "rv_t1", "note": "n1", "text": "z".repeat(8193)})
        ),
        (
            "too_large",
            "text is 8193 bytes; the limit is 8192 bytes. Nothing was saved.".into()
        )
    );
    assert_eq!(
        refusal(
            json!({"action": "request", "text": "Check it", "subject": {"kind": "file", "path": "plan.md"}})
        ),
        ("invalid_subject", text::INVALID_SUBJECT.into())
    );
    let missing = rig.dir.join("missing.md").to_string_lossy().into_owned();
    assert_eq!(
        refusal(
            json!({"action": "request", "text": "Check it", "subject": {"kind": "file", "path": missing}})
        ),
        (
            "file_unreadable",
            format!("{missing} can't be read, so no review was filed.")
        )
    );
    std::fs::write(rig.plan_path(), "plan").unwrap();
    assert_eq!(
        refusal(
            json!({"action": "request", "text": "Check it", "options": ["Yes", "No"],
                       "default_decision": "Maybe", "subject": {"kind": "file", "path": rig.plan_path()}})
        ),
        ("invalid_default", text::INVALID_DEFAULT.into())
    );
    assert_eq!(
        refusal(json!({"action": "request", "text": "Check it",
                       "subject": {"kind": "diff", "base": "nope", "head": "HEAD", "files": []}})),
        (
            "diff_range_unknown",
            "nope..HEAD isn't a commit range in this repository, so no review was filed.".into()
        )
    );
    // Nothing a refusal touched was written.
    let review = rig.store.review_get("rv_t1").unwrap().unwrap();
    assert!(review
        .notes
        .iter()
        .all(|note| note.replies.is_empty() && note.state == "open"));
    assert_eq!(rig.store.review_get("rv_req1").unwrap(), None);
}

#[test]
fn a_worker_route_cannot_call_the_review_tool_even_if_named_for_a_head() {
    let rig = Rig::new("reviews-routes");
    let refused = tool::call(
        &rig.store,
        &ReviewToolRoute {
            project_id: None,
            session: "ses-a",
            directory: "/",
            worker_route: true,
            call_key: None,
        },
        &json!({"action": "read"}),
        T0,
        || "rv_x".into(),
    )
    .unwrap_err();
    assert_eq!(refused.code, "worker_route");
}

#[test]
fn a_file_request_prepares_a_review_and_its_ask() {
    let rig = Rig::new("reviews-request");
    std::fs::write(rig.plan_path(), "hello\n").unwrap();
    let ToolOutcome::Request(prepared) = rig
        .tool(
            "ses-a",
            json!({"action": "request", "text": "Is the plan clear?",
                   "subject": {"kind": "file", "path": rig.plan_path()}}),
            T0,
        )
        .unwrap()
    else {
        panic!("a request files an ask");
    };
    assert_eq!(
        prepared.review.subject["sha256"],
        "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"
    );
    assert_eq!(prepared.review.subject["computer"], "test-machine");
    assert_eq!(
        prepared.review.ask_request_id.as_deref(),
        Some("ask_rv_req1")
    );
    assert_eq!(
        prepared.ask_params["options"],
        json!([{"label": "Approve"}, {"label": "Request changes"}])
    );
    assert_eq!(prepared.ask_params["defaultDecision"], "Request changes");
    assert_eq!(prepared.ask_params["recipientKind"], "user");
    assert_eq!(prepared.ask_params["askerSessionID"], "ses-a");
}

/// An earlier version could stop after it wrote the review and before it filed the question.
#[test]
fn a_review_whose_question_was_never_filed_says_so_when_read() {
    use prefrontal_core::ask::store::AskStore;

    let rig = Rig::new("reviews-without-question");
    std::fs::write(rig.plan_path(), "hello\n").unwrap();
    let request = json!({"action": "request", "text": "Is the plan clear?",
        "subject": {"kind": "file", "path": rig.plan_path()}});
    let ToolOutcome::Request(prepared) = rig.tool("ses-a", request, T0).unwrap() else {
        panic!("a request files an ask");
    };
    rig.store.review_create(&prepared.review).unwrap().unwrap();
    let read = || {
        let arguments = json!({"action": "read", "review": "rv_req1"});
        let ToolOutcome::Done { value, .. } = rig.tool("ses-a", arguments, T0).unwrap() else {
            panic!("a read answers at once");
        };
        value
    };
    assert_eq!(
        read()["askMissing"],
        "its question was never filed; request the review again"
    );

    let question = serde_json::from_value(json!({
        "requestID": "ask_rv_req1", "recipientKind": "user", "askerSessionID": "ses-a",
        "question": "Is the plan clear?", "askedAt": T0,
    }))
    .unwrap();
    rig.store.record(&question).unwrap();
    assert!(read().get("askMissing").is_none());
}

#[test]
fn a_round_core_cannot_deliver_shows_as_held_with_its_reason() {
    let rig = Rig::new("reviews-held");
    rig.store
        .register_inbox_test_head("head-c", "broca", "ses-c")
        .unwrap();
    let mut params = rig.create_params("s1");
    params["agent"] = json!("head-c");
    let reply = rig.op(OP_CREATE, params, T0).unwrap();
    assert_eq!(
        reply["review"]["rounds"][0]["delivery"],
        json!({"state": "held", "reason": "harness_cannot_start_turn", "harness": "broca"})
    );
    // An agent with no live residence (a session core was never told about).
    let mut params = rig.create_params("s2");
    params["agent"] = json!("head-gone");
    rig.store
        .register_inbox_test_head("head-gone", "opencode", "ses-gone")
        .unwrap();
    mark_head_in_transit(&rig.store, "head-gone");
    let reply = dispatch_with_id(OP_CREATE, &params, &rig.store, T0, || "rv_t2".into()).unwrap();
    assert_eq!(
        reply["review"]["rounds"][0]["delivery"],
        json!({"state": "held", "reason": "agent_not_live"})
    );
    let reply = dispatch_with_id(OP_CREATE, &rig.create_params("s3"), &rig.store, T0, || {
        "rv_t3".into()
    })
    .unwrap();
    assert_eq!(
        reply["review"]["rounds"][0]["delivery"],
        json!({"state": "pending"})
    );
}

#[test]
fn a_round_to_a_runner_head_shows_as_pending() {
    use prefrontal_core_store::runner_head::RunnerHeadBinding;

    let rig = Rig::new("reviews-runner-pending");
    let binding = RunnerHeadBinding {
        agent_id: "head-a".into(),
        runner_module: "broca".into(),
        harness: "broca".into(),
        native_session: "alfonso:head:head-a".into(),
        project_root: rig.dir.path().to_string_lossy().into_owned(),
        model: json!({"provider": "anthropic", "model": "claude", "variant": "high"}),
        plan: json!({"identity": "review-runner-plan"}),
        plan_identity: "review-runner-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    rig.store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    rig.store.record_runner_head_plan(&binding, T0).unwrap();
    assert!(rig
        .store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, T0)
        .unwrap());
    let residence = rig
        .store
        .inbox_target_residence(&InboxTarget::Head(binding.agent_id))
        .unwrap()
        .unwrap();
    assert_eq!(residence.harness, RUNNER_HEAD_ADAPTER);
    let reply = rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    assert_eq!(
        reply["review"]["rounds"][0]["delivery"],
        json!({"state": "pending"})
    );
}

#[test]
fn a_reply_push_names_the_agent_file_and_count_never_the_text() {
    let rig = Rig::new("reviews-push");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    for (note, text) in [("n1", "secret one"), ("n2", "secret two")] {
        let outcome = rig
            .tool(
                "ses-a",
                json!({"action": "reply", "review": "rv_t1", "note": note, "text": text}),
                T0,
            )
            .unwrap();
        assert!(
            matches!(outcome, ToolOutcome::Done { push_review: Some(ref id), .. } if id == "rv_t1")
        );
    }
    let review = rig.store.review_get("rv_t1").unwrap().unwrap();
    assert_eq!(notes_with_agent_reply_waiting(&review), 2);
    let plaintext = crate::push_sender::review_reply_push_plaintext(
        "rv_t1",
        T0,
        &subject_name(&review),
        notes_with_agent_reply_waiting(&review),
    );
    assert_eq!(
        plaintext,
        json!({"kind": "review_reply", "reviewId": "rv_t1", "eventAtMs": T0,
               "fileName": "plan.md", "repliedNotes": 2})
    );
    assert!(!plaintext.to_string().contains("secret"));
    // A state-only mark is not a reply and sends no push.
    let outcome = rig
        .tool(
            "ses-a",
            json!({"action": "reply", "review": "rv_t1", "note": "n3", "state": "done"}),
            T0,
        )
        .unwrap();
    assert!(matches!(
        outcome,
        ToolOutcome::Done {
            push_review: None,
            ..
        }
    ));
}

/// A repository with two commits, made with fixed names and dates so its
/// commit ids are the same on every run.
pub fn fixture_repository(root: &Path) -> (String, String) {
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .env("GIT_AUTHOR_NAME", "Fixture")
            .env("GIT_AUTHOR_EMAIL", "fixture@example.com")
            .env("GIT_COMMITTER_NAME", "Fixture")
            .env("GIT_COMMITTER_EMAIL", "fixture@example.com")
            .env("GIT_AUTHOR_DATE", "2023-11-14T00:00:00Z")
            .env("GIT_COMMITTER_DATE", "2023-11-14T00:00:00Z")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env_remove("GIT_CONFIG_COUNT")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    std::fs::create_dir_all(root).unwrap();
    git(&["init", "-q", "-b", "main"]);
    std::fs::write(root.join("a.rs"), "fn a() {}\n").unwrap();
    std::fs::write(root.join("old.txt"), "one\ntwo\nthree\n").unwrap();
    std::fs::write(root.join("b.md"), "# B\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(root.join("a.rs"), "fn a() {\n    b();\n}\n").unwrap();
    std::fs::rename(root.join("old.txt"), root.join("new.txt")).unwrap();
    std::fs::remove_file(root.join("b.md")).unwrap();
    std::fs::write(root.join("c.md"), "# C\n").unwrap();
    git(&["add", "-A"]);
    git(&["commit", "-q", "-m", "head"]);
    let head = git(&["rev-parse", "HEAD"]);
    (base, head)
}

pub fn diff_create_params(repository: &Path, base: &str, head: &str) -> Value {
    let repo = repository.to_string_lossy();
    json!({
        "agent": "head-a",
        "sendId": "d1",
        "subject": {"kind": "diff", "repository": repo, "base": base, "head": head, "files": [
            {"path": format!("{repo}/c.md"), "confidence": "high", "reason": "New doc."},
            {"path": format!("{repo}/a.rs"), "confidence": "low", "reason": "Touches the hot path."},
        ]},
        "notes": [{"clientNoteId": "c1", "kind": "question", "text": "Why call b here?",
                   "anchor": {"path": "a.rs", "side": "new", "startLine": 2, "endLine": 2, "exact": "    b();"}}],
    })
}

#[test]
fn a_diff_review_snapshots_its_range_and_pages_it_least_confident_first() {
    let rig = Rig::new("reviews-diff");
    let repository: PathBuf = rig.dir.join("repo");
    let (base, head) = fixture_repository(&repository);
    let reply = rig
        .op(OP_CREATE, diff_create_params(&repository, &base, &head), T0)
        .unwrap();
    assert_eq!(reply["review"]["rounds"][0]["hasSnapshot"], true);
    let page = rig
        .op(OP_DIFF, json!({"review": "rv_t1", "round": 1}), T0)
        .unwrap();
    assert_eq!(page["fileCount"], 4);
    let order: Vec<_> = page["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| {
            (
                file["path"].as_str().unwrap().to_string(),
                file["status"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(order[0], ("a.rs".to_string(), "modified".to_string()));
    assert_eq!(order[1], ("c.md".to_string(), "added".to_string()));
    let renamed = page["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["status"] == "renamed")
        .unwrap();
    assert_eq!(renamed["oldPath"], "old.txt");
    assert!(page["files"][0]["hunks"]
        .as_str()
        .unwrap()
        .starts_with("@@"));
    assert_eq!(page["files"][0]["confidence"], "low");
    assert_eq!(page["nextFileCursor"], Value::Null);
    // The message names the repository folder and both commits.
    let items = rig.review_items("head-a");
    let rendered = rig.rendered(&items[0]);
    assert!(rendered.contains(&format!(
        "Review rv_t1 of repo {}..{} (1 notes)\n\n[n1] Question on a.rs line 2 (new): \"    b();\"\nWhy call b here?",
        &base[..9],
        &head[..9]
    )), "{rendered}");
    // The snapshot outlives the repository: it was read once, when the
    // round was made.
    std::fs::remove_dir_all(&repository).unwrap();
    let again = rig
        .op(
            OP_DIFF,
            json!({"review": "rv_t1", "round": 1, "fileCursor": "2"}),
            T0,
        )
        .unwrap();
    assert_eq!(again["files"].as_array().unwrap().len(), 2);
}

#[test]
fn a_review_request_answer_carries_the_verdict_and_the_round() {
    let rig = Rig::new("reviews-answer-message");
    let mut params = rig.create_params("s1");
    params["notes"] = json!([]);
    rig.op(OP_CREATE, params, T0).unwrap();
    let review = rig.store.review_get("rv_t1").unwrap().unwrap();
    assert_eq!(
        answer_message(&rig.store, &review, "Approve"),
        "Verdict: Approve."
    );
}

#[test]
fn the_watch_cursor_returns_only_later_events() {
    let rig = Rig::new("reviews-watch");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    let first = rig.op(OP_WATCH, json!({"review": "rv_t1"}), T0).unwrap();
    assert_eq!(first["events"].as_array().unwrap().len(), 1);
    // The cursor names the review it belongs to and is held as opaque text.
    assert_eq!(first["cursor"], json!("rv_t1:1"));
    let cursor = first["cursor"].as_str().unwrap().to_string();
    let empty = rig
        .op(OP_WATCH, json!({"review": "rv_t1", "cursor": cursor}), T0)
        .unwrap();
    assert!(empty["events"].as_array().unwrap().is_empty());
    assert_eq!(empty["cursor"], json!(cursor));
}

#[test]
fn a_cursor_the_watch_cannot_resume_from_is_refused_with_its_reason() {
    let rig = Rig::new("reviews-watch-cursor-refusals");
    rig.op(OP_CREATE, rig.create_params("s1"), T0).unwrap();
    // The opening round is event 1; nothing is event 2 or later.
    for (cursor, reason) in [
        ("not-a-cursor", "malformed"),
        ("rv_t1:not-a-number", "malformed"),
        ("rv_other:1", "other_review"),
        ("rv_t1:2", "ahead"),
        ("rv_t1:9999", "ahead"),
        ("1", "legacy"),
    ] {
        let refused = rig
            .op(OP_WATCH, json!({"review": "rv_t1", "cursor": cursor}), T0)
            .unwrap_err();
        assert_eq!(refused.code, "invalid_cursor", "{cursor}");
        assert_eq!(refused.message, "cursor is not one review.watch returned");
        assert_eq!(refused.detail, Some(json!({"reason": reason})), "{cursor}");
    }
    // A cursor at the review's last event is current, not ahead.
    let current = rig
        .op(
            OP_WATCH,
            json!({"review": "rv_t1", "cursor": "rv_t1:1"}),
            T0,
        )
        .unwrap();
    assert!(current["events"].as_array().unwrap().is_empty());
    assert_eq!(current["cursor"], json!("rv_t1:1"));
    // A cursor naming another review is caught even though the shared event
    // sequence would read its position as a plain number: this review's
    // newest event is 1, so position 1 exists and only the name is wrong.
    let other = rig
        .op(
            OP_WATCH,
            json!({"review": "rv_t1", "cursor": "rv_t2:1"}),
            T0,
        )
        .unwrap_err();
    assert_eq!(other.code, "invalid_cursor");
    assert_eq!(other.detail, Some(json!({"reason": "other_review"})));
}
