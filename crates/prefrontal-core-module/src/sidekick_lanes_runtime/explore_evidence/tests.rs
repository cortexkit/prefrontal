use std::future::ready;

use serde_json::json;

use super::*;
use crate::llm_runner_consumer::read_page_from_wire_value;
use crate::sidekick::lanes::reads::refused_paths;

fn head(version: u64, last: u64) -> Value {
    json!({"incarnation":"fixture", "history_version":version, "last_ordinal":last})
}

fn page(version: u64, messages: Vec<Value>, next: Option<u64>) -> LlmRunnerReadPage {
    let mut body = json!({"incarnation":"fixture", "history_version":version,
        "lineage_state":{}, "messages":messages});
    if let Some(next) = next {
        body["next_from_ordinal"] = json!(next);
    }
    read_page_from_wire_value(body).unwrap()
}

fn call(at: u64, id: &str, path: &str) -> Value {
    json!({"ordinal":at, "mid":format!("message-{at}"), "completed_at_ms":at,
        "message":{"role":"assistant", "content":[{"type":"tool_call", "tool_call_id":id,
            "tool_name":"read", "input":{"filePath":path}}]}})
}

fn result(at: u64, id: &str, text: &str) -> Value {
    json!({"ordinal":at, "mid":format!("message-{at}"),
        "message":{"role":"tool", "content":[{"type":"tool_result", "tool_call_id":id,
            "output":{"kind":"text", "text":text}}]}})
}

fn refusal(at: u64, id: &str) -> Value {
    json!({"ordinal":at, "mid":format!("message-{at}"),
        "message":{"role":"tool", "content":[{"type":"tool_result", "tool_call_id":id,
            "is_error":true, "output":{"kind":"error", "message":"path outside project root"}}]}})
}

#[tokio::test]
async fn refused_paths_come_from_the_citation_check_and_only_later_rows_are_read() {
    let root = Path::new("/checkout");
    let memo = Memo::default();
    let checked = vec![
        call(1, "early", "/sibling/early.rs"),
        refusal(2, "early"),
        // The result arrives after the check, on a page of its own.
        call(3, "late", "/sibling/late.rs"),
    ];
    let reads = read(
        root,
        Some(&memo),
        |from| {
            assert_eq!(from, 0);
            ready(Ok(page(1, checked.clone(), None)))
        },
        ready(None),
    )
    .await
    .unwrap();
    assert!(reads.is_empty());

    // The session has ended, so its source text is released.
    release_reads(&memo);
    let mut ranges = Vec::new();
    let paths = refused(
        root,
        &memo,
        |from| {
            ranges.push(from);
            ready(Ok(page(1, vec![refusal(4, "late")], None)))
        },
        ready(Some(head(1, 4))),
    )
    .await
    .unwrap();
    assert_eq!(
        ranges,
        [4],
        "the checked rows must not cross the wire again"
    );
    let mut whole = checked;
    whole.push(refusal(4, "late"));
    assert_eq!(paths, refused_paths(root, &page(1, whole, None)));
    assert_eq!(paths.len(), 2);
}

#[tokio::test]
async fn refused_paths_of_another_history_version_are_read_again_from_the_start() {
    let root = Path::new("/checkout");
    let memo = Memo::default();
    read(
        root,
        Some(&memo),
        |_| {
            ready(Ok(page(
                1,
                vec![call(1, "old", "/sibling/old.rs"), refusal(2, "old")],
                None,
            )))
        },
        ready(None),
    )
    .await
    .unwrap();

    // The refused call and its result lie on two pages.
    let rows = [call(1, "new", "/sibling/new.rs"), refusal(2, "new")];
    let mut ranges = Vec::new();
    let paths = refused(
        root,
        &memo,
        |from| {
            ranges.push(from);
            ready(Ok(match from {
                0 => page(2, vec![rows[0].clone()], Some(2)),
                2 => page(2, vec![rows[1].clone()], None),
                _ => panic!("unexpected cursor {from}"),
            }))
        },
        ready(Some(head(2, 2))),
    )
    .await
    .unwrap();
    assert_eq!(ranges, [0, 2]);
    assert_eq!(paths, [Path::new("/sibling/new.rs")]);
}

#[tokio::test]
async fn explore_evidence_reuses_the_same_range_and_reads_only_appended_pages() {
    let root = Path::new("/checkout");
    let memo = Memo::default();
    let first = call(1, "prefix", "prefix.rs");
    let first_result = result(2, "prefix", "1: prefix contents");
    let pending = call(3, "tail", "tail.rs");
    let tail_result = result(4, "tail", "8: tail contents");
    let mut ranges = Vec::new();
    let at_submit = read(
        root,
        Some(&memo),
        |from| {
            ranges.push(from);
            ready(Ok(match from {
                0 => page(1, vec![first.clone()], Some(2)),
                2 => page(1, vec![first_result.clone(), pending.clone()], None),
                _ => panic!("unexpected cursor {from}"),
            }))
        },
        ready(None),
    )
    .await
    .unwrap();
    assert_eq!(ranges, [0, 2]);
    assert_eq!(at_submit.len(), 1);
    assert_eq!(at_submit[0].path, root.join("prefix.rs"));

    let same = read(
        root,
        Some(&memo),
        |from| -> std::future::Ready<_> {
            panic!("completion reread the same range from {from}");
        },
        ready(Some(head(1, 3))),
    )
    .await
    .unwrap();
    assert_eq!(same, at_submit);

    let appended = read(
        root,
        Some(&memo),
        |from| {
            ranges.push(from);
            assert_eq!(from, 4, "only the new result should cross the wire");
            ready(Ok(page(1, vec![tail_result.clone()], None)))
        },
        ready(Some(head(1, 4))),
    )
    .await
    .unwrap();
    assert_eq!(ranges, [0, 2, 4]);
    let full = page(1, vec![first, first_result, pending, tail_result], None);
    assert_eq!(appended, from_transcript_messages(root, &full.messages));
    assert_eq!(appended[1].path, root.join("tail.rs"));
    assert_eq!(appended[1].ranges, [(8, 8)]);
}

#[tokio::test]
async fn explore_evidence_does_not_mix_a_changed_history_with_the_cached_prefix() {
    let root = Path::new("/checkout");
    let memo = Memo::default();
    let mut ranges = Vec::new();
    let old = read(
        root,
        Some(&memo),
        |from| {
            ranges.push(from);
            ready(Ok(page(
                1,
                vec![call(1, "old", "old.rs"), result(2, "old", "1: old")],
                None,
            )))
        },
        ready(None),
    )
    .await
    .unwrap();
    assert_eq!(old[0].path, root.join("old.rs"));

    let fresh = read(
        root,
        Some(&memo),
        |from| {
            ranges.push(from);
            ready(Ok(match from {
                // The history changed after the head check but before the suffix arrived.
                3 => page(2, vec![result(3, "new", "11: new")], None),
                0 => page(
                    2,
                    vec![call(1, "new", "new.rs"), result(3, "new", "11: new")],
                    None,
                ),
                _ => panic!("unexpected cursor {from}"),
            }))
        },
        ready(Some(head(1, 3))),
    )
    .await
    .unwrap();
    assert_eq!(ranges, [0, 3, 0]);
    assert_eq!(fresh.len(), 1);
    assert_eq!(fresh[0].path, root.join("new.rs"));
    assert_eq!(fresh[0].ranges, [(11, 11)]);
}

#[tokio::test]
async fn explore_evidence_refreshes_an_unfinished_assistant_at_the_same_ordinal() {
    let root = Path::new("/checkout");
    let memo = Memo::default();
    let mut unfinished = call(3, "draft", "draft.rs");
    unfinished
        .as_object_mut()
        .unwrap()
        .remove("completed_at_ms");
    let original = read(
        root,
        Some(&memo),
        |from| {
            assert_eq!(from, 0);
            ready(Ok(page(
                1,
                vec![
                    call(1, "prefix", "prefix.rs"),
                    result(2, "prefix", "1: prefix"),
                    unfinished.clone(),
                ],
                None,
            )))
        },
        ready(None),
    )
    .await
    .unwrap();
    let completed = read(
        root,
        Some(&memo),
        |from| {
            assert_eq!(from, 3, "refresh the mutable tail, not the sealed prefix");
            ready(Ok(page(1, vec![call(3, "done", "done.rs")], None)))
        },
        ready(Some(head(1, 3))),
    )
    .await
    .unwrap();
    assert_eq!(original, completed);
    assert_eq!(completed[0].path, root.join("prefix.rs"));
}
