//! Reads of a chat's end, which must stay small however long the chat is.

use std::path::Path;

use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};

use super::*;
use crate::test_support::runner::{chat_calls, chat_history, chat_reads, chat_result, chat_runner};

const ROOT: &str = "/project";

type Read = (Vec<CanonicalMessage>, Option<String>);

async fn newest_step(rows: Vec<Value>, fresh: bool) -> (Read, Vec<Value>) {
    let runner = chat_runner(rows);
    let consumer = runner.consumer();
    let read = consumer.read_newest_step(Path::new(ROOT), "worker");
    let read = if fresh {
        observation::fresh(read).await
    } else {
        read.await
    };
    (read.unwrap(), chat_reads(&runner))
}

fn call_ids(messages: &[CanonicalMessage]) -> Vec<&str> {
    let parts = messages.iter().flat_map(|message| &message.parts);
    parts
        .filter_map(|part| match part {
            CanonicalPart::ToolCall { call_id, .. } => call_id.as_deref(),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_chat_of_5000_messages_costs_one_small_page() {
    let mut rows = chat_history(2_500, 10_000_000);
    rows.push(chat_calls(5_001, 10_001_000, &["open"]));
    let ((messages, gap), reads) = newest_step(rows, false).await;
    assert_eq!(gap, None);
    assert_eq!(messages.len(), 20);
    assert_eq!(call_ids(&messages).last(), Some(&"open"));
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0]["limit"], 20);
    assert_eq!(reads[0]["max_bytes"], 256 * 1024);
    assert!(reads[0]["from_ordinal"].is_null());
}

#[tokio::test]
async fn a_page_cut_after_the_calls_is_followed_by_one_more() {
    let mut rows = chat_history(50, 10_000_000);
    rows.push(chat_calls(101, 10_001_000, &["answered", "open"]));
    let large = "x".repeat(300 * 1024);
    rows.push(chat_result(102, 10_002_000, "answered", &large));
    let ((messages, gap), reads) = newest_step(rows, false).await;
    assert_eq!(gap, None);
    let calls = call_ids(&messages);
    assert!(calls.ends_with(&["answered", "open"]), "{calls:?}");
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[1]["from_ordinal"], 82);
    assert_eq!(reads[1]["limit"], 20);
}

#[tokio::test]
async fn a_step_beyond_two_pages_is_unknown_and_only_a_fresh_read_looks_further() {
    let ids: Vec<String> = (0..45).map(|call| format!("call-{call}")).collect();
    let mut calls: Vec<&str> = ids.iter().map(String::as_str).collect();
    calls.push("open");
    let mut rows = chat_history(50, 10_000_000);
    rows.push(chat_calls(101, 10_001_000, &calls));
    for (ordinal, id) in (102..).zip(&ids) {
        rows.push(chat_result(ordinal, 10_002_000, id, "done"));
    }

    let ((messages, gap), reads) = newest_step(rows.clone(), false).await;
    assert!(messages.is_empty());
    assert_eq!(reads.len(), 2);
    assert!(gap.is_some());
    assert!(!gap_is_tolerable(gap.as_deref(), Some("watchdog")));

    let all = rows.len();
    let ((messages, gap), reads) = newest_step(rows, true).await;
    assert_eq!((messages.len(), gap), (all, None));
    assert!(reads.len() > 2);
}

#[tokio::test]
async fn an_older_page_that_lost_its_newest_messages_proves_nothing() {
    // The older page would hold too much, so it ends before the newest step. The step it
    // does hold must not pass for the newest one.
    let large = "x".repeat(1_200 * 1024);
    let rows = vec![
        chat_calls(1, 1_000, &["first", "second"]),
        chat_result(2, 2_000, "first", &large),
        chat_result(3, 3_000, "second", &large),
        chat_calls(4, 4_000, &["third", "open"]),
        chat_result(5, 5_000, "third", &large),
    ];
    let ((messages, gap), reads) = newest_step(rows, false).await;
    assert!(messages.is_empty() && gap.is_some());
    assert_eq!(reads.len(), 2);
}

#[tokio::test]
async fn a_chat_without_an_answer_yet_is_known_to_have_none() {
    let prompt = json!({"ordinal": 1, "mid": "m1", "created_at_ms": 1_000,
        "message": {"role": "user", "content": [{"type": "text", "text": "Start."}]}});
    for rows in [vec![], vec![prompt]] {
        let count = rows.len();
        let ((messages, gap), reads) = newest_step(rows, false).await;
        assert_eq!((messages.len(), gap), (count, None));
        assert_eq!(reads.len(), 1);
    }
}
