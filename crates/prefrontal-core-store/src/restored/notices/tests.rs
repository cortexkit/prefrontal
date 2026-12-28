use serde_json::{json, Value};

use super::*;
use crate::restored::{
    inbox::RetiredItem, messages::UndeliveredMessage, questions::ClosedQuestion, AwaitingReview,
    CutOffWork, DroppedRoomPost, DroppedRoomWrite,
};

fn restored(this_computer: bool) -> Restored<'static> {
    Restored {
        run: "copy-run",
        document_sha256: None,
        old_name: "Old computer",
        old_machine_id: "old-machine",
        copied_at_ms: 60_000,
        this_computer,
        here: None,
        gone_fonsos: &[],
        now: 90_000,
    }
}

fn head(has_project: bool) -> Fonso {
    Fonso {
        id: "local".into(),
        has_project,
    }
}

fn cutoff(kind: CutOffKind, id: &str, title: &str, at_ms: i64) -> CutOffWork {
    CutOffWork {
        agent_id: Some("local".into()),
        id: id.into(),
        title: title.into(),
        kind,
        branch: Some("work/branch".into()),
        last_commit: Some("1234567890abcdefgh".into()),
        at_ms,
    }
}

#[test]
fn exact_report_for_every_list() {
    let report = PutToRest {
        cut_off: vec![
            cutoff(CutOffKind::Import, "import", "Data", 30_000),
            cutoff(CutOffKind::Review, "r1", "Review\nthis", 32_000),
            cutoff(CutOffKind::Worker, "w1", "Worker job", 1_000),
            cutoff(CutOffKind::Plan, "p1", "Long plan", 35_000),
            cutoff(CutOffKind::Hire, "hire", "Helper", 34_000),
            cutoff(CutOffKind::Sidekick, "hidden", "Sidekick", 36_000),
        ],
        awaiting_review: vec![AwaitingReview {
            agent_id: Some("local".into()),
            id: "w2".into(),
            title: "Ready".into(),
            branch: Some("work/ready".into()),
            at_ms: 36_000,
        }],
        closed_questions: vec![ClosedQuestion {
            agent_id: Some("local".into()),
            id: "ask_one".into(),
            question: "Can we\nship?".into(),
            at_ms: 22_000,
        }],
        retired_items: vec![
            waiting_item("user_message", json!({}), "hello\n again", 40_000),
            waiting_item("worker_notice", json!({}), "Half\nway", 38_000),
            waiting_item(
                "user_answer",
                json!({"key":"ask_two"}),
                "Question: …",
                37_000,
            ),
            waiting_item(
                "user_clarification",
                json!({"key":"ask_one"}),
                "Why?",
                36_000,
            ),
            waiting_item("room_post", json!({"room_id":"rm_1"}), "", 35_000),
            waiting_item("worker_completion", json!({"task_id":"bg_1"}), "", 34_000),
        ],
        undelivered_messages: vec![
            UndeliveredMessage {
                id: "pm_in".into(),
                sender: Some("remote".into()),
                recipient: Some("local".into()),
                from_name: "Other".into(),
                to_name: "Here".into(),
                at_ms: 41_000,
            },
            UndeliveredMessage {
                id: "pm_out".into(),
                sender: Some("local".into()),
                recipient: Some("remote".into()),
                from_name: "Here".into(),
                to_name: "Other".into(),
                at_ms: 44_000,
            },
        ],
        dropped_room_posts: vec![DroppedRoomPost {
            room_id: "room".into(),
            room_title: "Team".into(),
            author: prefrontal_core::rooms::types::RoomIdentity::new("pi", "head"),
            author_agent_id: Some("local".into()),
            text: "post\ntext".into(),
            at_ms: 43_000,
        }],
        dropped_room_writes: vec![DroppedRoomWrite {
            room_id: "room".into(),
            room_title: "Team".into(),
            kind: "invite".into(),
            agent_id: Some("local".into()),
            invitee_name: Some("Guest".into()),
            at_ms: 42_000,
        }],
        ..PutToRest::default()
    };
    let text = render(&restored(false), &report, &head(true));
    assert_eq!(
        text,
        r#"This computer was brought back from the backup of "Old computer", made 1970-01-01 00:01:00 UTC. Whatever happened after that is missing: in this chat, on your board, in messages, and in work that you gave to others.

Nothing was started again. What was under way may have been finished, half done or not begun. Look before you repeat anything.

Cut off:
- worker w1 "Worker job", branch work/branch, last commit 1234567
- review r1 "Review this"
- plan p1 "Long plan"
- hire "Helper"
- import "Data"

Deliveries that waited for your review; their branches may be missing in the project's folder:
- w2 "Ready", branch work/ready

Waiting for you then, not delivered again:
- pm_in from Other, 1970-01-01 00:00:41: read it with peer_inbox(action="read", pmid="pm_in")
- the user, 1970-01-01 00:00:40: "hello again"
- Worker notice, 1970-01-01 00:00:38: "Half way"
- the user's answer to ask_two, 1970-01-01 00:00:37: read it with ask(action="read", id="ask_two")
- the user's question about ask_one, 1970-01-01 00:00:36: read it with ask(action="read", id="ask_one")
- posts in the room "Team", 1970-01-01 00:00:35: read it with room_wait(room_id="rm_1", budget_ms=0)
- your worker bg_1 ended, 1970-01-01 00:00:34: read it with work(action="show", id="bg_1")

Your questions to the user were closed. Ask again what still matters:
- ask_one "Can we ship?"

Not known whether they arrived:
- your message pm_out to Other
- your post in Team, 1970-01-01 00:00:43: "post text"
- your change to the room Team, 1970-01-01 00:00:42: invited Guest

The project's folder may be older or newer than this chat. Look at it first."#
    );
}

fn waiting_item(family: &str, source: Value, text: &str, at_ms: i64) -> RetiredItem {
    RetiredItem::new(
        "local".into(),
        family,
        &source,
        text,
        Some("Team".into()),
        at_ms,
    )
}

#[test]
fn a_backup_that_names_no_computer_and_no_time_gets_a_whole_sentence() {
    let mut unnamed = restored(false);
    unnamed.old_name = " ";
    let text = render(&unnamed, &PutToRest::default(), &head(false));
    assert!(text.starts_with("This computer was brought back from the backup of another computer, made 1970-01-01 00:01:00 UTC. Whatever"), "{text}");
    unnamed.copied_at_ms = 0;
    let text = render(&unnamed, &PutToRest::default(), &head(false));
    assert!(
        text.starts_with(
            "This computer was brought back from the backup of another computer. Whatever"
        ),
        "{text}"
    );
}

#[test]
fn empty_report_and_missing_project_omit_optional_text() {
    let report = PutToRest::default();
    let empty = render(&restored(true), &report, &head(true));
    assert_eq!(empty, "This computer's data was brought back from its own backup, made 1970-01-01 00:01:00 UTC. Whatever happened after that is missing: in this chat, on your board, in messages, and in work that you gave to others.\n\nNothing was started again. What was under way may have been finished, half done or not begun. Look before you repeat anything.\n\nThe project's folder may be older or newer than this chat. Look at it first.");
    assert_eq!(
        render(&restored(true), &report, &head(false)),
        empty.split("\n\nThe project's folder").next().unwrap()
    );
}

#[test]
fn notice_caps_each_list_and_shortens_later_lists_first() {
    let mut report = PutToRest::default();
    for i in 0..12 {
        report
            .cut_off
            .push(cutoff(CutOffKind::Worker, &format!("w{i}"), "job", i));
    }
    report.retired_items.push(waiting_item(
        "user_message",
        json!({}),
        &"界".repeat(201),
        20,
    ));
    for i in 0..10 {
        report.closed_questions.push(ClosedQuestion {
            agent_id: Some("local".into()),
            id: format!("ask{i}"),
            question: "界".repeat(500),
            at_ms: i,
        });
    }
    let text = render(&restored(false), &report, &head(true));
    assert!(text.len() < MAX_NOTICE_BYTES);
    assert!(text.starts_with("This computer was brought back"));
    assert_eq!(text.matches("- worker ").count(), 10);
    assert!(
        text.contains("- worker w2 \"job\", branch work/branch, last commit 1234567\n- and 2 more: work(action=\"list\", all=true)")
    );
    assert!(text.contains(&format!(": \"{}\"\n\nYour questions", "界".repeat(200))));
    assert!(text.contains("- ask9 "));
    assert!(!text.contains("- ask0 "));
}
