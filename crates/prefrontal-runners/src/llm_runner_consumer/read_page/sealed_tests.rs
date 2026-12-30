//! Reads of a session whose older messages were closed into a sealed part while
//! it ran, as a long worker's are.

use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};

use super::*;
use crate::test_support::runner::ScriptedBroca;

const BORDER: u64 = 3;
const NEWEST: u64 = 5;

fn refusal(code: &str, reason: Option<&str>) -> Value {
    let mut detail = json!({"through": {"ordinal": BORDER, "mid": "m3", "tag_checkpoint": 3}});
    if let Some(reason) = reason {
        detail["reason"] = json!(reason);
    }
    json!({"code": code, "message": "refused", "detail": detail})
}

/// Serves pages as the contract does: a page never mixes closed and ordinary
/// rows, and one that would hold closed rows needs the caller's request.
fn runner(declares: bool, unreadable: Option<&'static str>) -> Arc<ScriptedBroca> {
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], OP_SESSION_READ);
            let params = &request["params"];
            // Without a start, the newest page.
            let from = params["from_ordinal"].as_u64().unwrap_or(BORDER + 1).max(1);
            let closed = from <= BORDER;
            if closed && params[INCLUDE_SEALED] != true {
                return Err(refusal(SEALED_HISTORY_NOT_REQUESTED, None));
            }
            if let Some(reason) = unreadable.filter(|_| closed) {
                return Err(refusal(SEALED_PART_UNREADABLE, Some(reason)));
            }
            let end = if closed { BORDER } else { NEWEST };
            let rows: Vec<Value> = (from..=end)
                .map(|ordinal| {
                    let role = if ordinal % 2 == 1 {
                        "user"
                    } else {
                        "assistant"
                    };
                    json!({"ordinal": ordinal, "mid": format!("m{ordinal}"), "role": role,
                    "message": {"role": role, "content": [
                        {"type": "text", "text": format!("message {ordinal}")}
                    ]}})
                })
                .collect();
            let mut page = json!({
                "messages": rows, "history_version": 1, "incarnation": "chat",
                "next_from_ordinal": closed.then_some(BORDER + 1),
            });
            if closed {
                page["row_shape"] = json!(row_shapes::BROCA);
            }
            Ok(page)
        })
    }));
    let groups = if declares {
        json!([SEALED_HISTORY])
    } else {
        json!([])
    };
    *runner.description.lock().unwrap() =
        json!({"majors": [{"version": "llm-runner/v1"}], "capabilities": groups});
    runner
}

fn requests(runner: &ScriptedBroca) -> Vec<Value> {
    let calls = runner.calls.lock().unwrap();
    calls
        .iter()
        .map(|(_, _, request)| request)
        .filter(|request| request["method"] == OP_SESSION_READ)
        .map(|request| request["params"].clone())
        .collect()
}

async fn read(runner: &Arc<ScriptedBroca>) -> (Vec<String>, Option<String>) {
    let (messages, gap) = runner
        .consumer()
        .read_with_diagnostics(Path::new("/project"), "bg_long")
        .await
        .unwrap();
    let texts = messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            prefrontal_core::manager::canonical::CanonicalPart::Text { text } => Some(text.clone()),
            _ => None,
        })
        .collect();
    (texts, gap)
}

#[tokio::test]
async fn a_long_session_is_read_completely_across_the_border() {
    let runner = runner(true, None);
    let (texts, gap) = read(&runner).await;
    let all: Vec<_> = (1..=NEWEST).map(|n| format!("message {n}")).collect();
    assert_eq!((texts, gap), (all, None));
    let requests = requests(&runner);
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|params| params[INCLUDE_SEALED] == true));
}

#[tokio::test]
async fn only_a_runner_that_knows_the_member_gets_it() {
    // One that never seals serves ordinary rows from the start.
    let plain = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async { Ok(json!({"messages": [], "history_version": 1, "incarnation": "chat"})) })
    }));
    *plain.description.lock().unwrap() =
        json!({"majors": [{"version": "llm-runner/v1"}], "capabilities": []});
    read(&plain).await;
    assert!(requests(&plain)
        .iter()
        .all(|params| params.get(INCLUDE_SEALED).is_none()));

    // The description held here predates the runner's update. The refusal shows it.
    let updated = runner(false, None);
    assert_eq!(read(&updated).await.0.len(), NEWEST as usize);
}

#[tokio::test]
async fn an_unreadable_part_costs_only_its_own_messages() {
    for reason in ["key_unavailable", "io", "missing", "damaged"] {
        let runner = runner(true, Some(reason));
        let (texts, gap) = read(&runner).await;
        assert_eq!(texts, ["message 4", "message 5"], "{reason}");
        assert_eq!(
            gap.as_deref(),
            Some("sealed_part_unreadable_from_0_through_3")
        );
        for caller in [
            "quota_reroute",
            "model_route_refusal",
            "stream_cut_progress",
        ] {
            assert!(!gap_is_tolerable(gap.as_deref(), Some(caller)), "{caller}");
            assert!(gap_is_tolerable(None, Some(caller)), "{caller}");
        }
        assert!(gap_is_tolerable(gap.as_deref(), Some("watchdog")));
    }
    let older_gap = Some("before_lineage_start_at_0");
    assert!(gap_is_tolerable(older_gap, Some("quota_reroute")));
}

#[test]
fn a_border_sent_as_a_bare_number_is_read_too() {
    for through in [
        json!(3),
        json!({"ordinal": 3, "mid": "m3", "tag_checkpoint": 3}),
    ] {
        let error = LlmRunnerConsumerError::Module {
            method: OP_SESSION_READ.into(),
            code: SEALED_PART_UNREADABLE.into(),
            message: "refused".into(),
            detail: Some(json!({"through": through, "reason": "missing"})),
        };
        assert_eq!(unreadable_part_end(&error), Some(3));
    }
}

#[tokio::test]
async fn rows_of_an_unknown_shape_are_an_error_not_an_empty_page() {
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async {
            Ok(
                json!({"messages": [], "history_version": 1, "incarnation": "chat",
                "row_shape": "a-later-shape"}),
            )
        })
    }));
    let error = runner
        .consumer()
        .read(Path::new("/project"), "bg_long")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("a-later-shape"), "{error}");
}

#[tokio::test]
async fn a_read_that_needs_send_ids_crosses_the_border_too() {
    let runner = runner(true, None);
    let consumer = runner.consumer();
    let read = |from| consumer.read_page_with_facts(Path::new("/project"), "bg_long", from, 100);
    let page = super::super::finish_read_pages(read(0).await.unwrap(), 0, read)
        .await
        .unwrap();
    assert_eq!(page.messages.len(), NEWEST as usize);
    let facts = read_params(Some(0), 100, true);
    let forced = facts.as_object().unwrap();
    for sent in requests(&runner) {
        assert_eq!(sent[INCLUDE_SEALED], true);
        assert!(forced.keys().all(|key| sent.get(key).is_some()), "{sent}");
    }
}
