//! Third-Party Harnesses' `session.read` pages of results the runner cut
//! (`test-vectors/synthetic-readers-v1/thalamus-reader-checks/read-cut-v2`), the same cases as the
//! display set beside it, read through the production page decoder and the
//! transcript readers that consume its tool results.

use super::thalamus_display_cut_v2_tests::{cut_text_problems, failed_case, NOTE_START};
use super::{
    contract_read_reply, parse_envelope, read_snapshot_from_page, service_items, CanonicalPart,
    LlmRunnerReadPagePart, OP_SESSION_READ,
};
use serde_json::Value;
use std::path::Path;

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/synthetic-readers-v1/thalamus-reader-checks/read-cut-v2"
);

fn sample(name: &str) -> Vec<u8> {
    std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn has_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(fields) => fields
            .iter()
            .any(|(name, value)| name == key || has_key(value, key)),
        Value::Array(items) => items.iter().any(|item| has_key(item, key)),
        _ => false,
    }
}

/// A result's text as its host stored it. Hosts that keep the note as a part of
/// its own (Pi, OpenCode 2's successful output) are joined with nothing between
/// the parts, the way the display row's `content` joins them, so the check sees
/// whether the note part itself starts a line. OpenCode 2 stores a failed
/// result as an error object whose `message` holds the text.
fn stored_text(content: &Value) -> Option<String> {
    match content {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                (part["type"] == "text")
                    .then(|| part["text"].as_str())
                    .flatten()
            })
            .collect::<Option<String>>(),
        _ => super::full_message::text_output(content)
            .or_else(|| content["message"].as_str())
            .map(str::to_owned),
    }
}

#[test]
fn sample_integrity() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;

    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "e87df8631d8d8f5d3d5f6d41adfe5094af63f5b7a67b3bab99c6d51c08fe0e7e"
    );
    let mut names = BTreeSet::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert!(names.insert(name), "duplicate fixture: {name}");
        assert_eq!(
            format!("{:x}", Sha256::digest(sample(name))),
            digest,
            "{name}"
        );
    }
    assert!(names.contains("README.md"));
    assert_eq!(names.len(), 23);
}

#[test]
fn read_pages_keep_each_cut_result_paired_with_its_call_and_the_note_on_its_own_line() {
    let manifest = String::from_utf8(sample("SHA256SUMS")).unwrap();
    let mut problems = Vec::new();
    let mut count = 0;
    for name in manifest
        .lines()
        .map(|line| line.split_once("  ").unwrap().1)
        .filter(|name| name.ends_with(".json"))
    {
        count += 1;
        let body = sample(name);
        let captured: Value = serde_json::from_slice(&body).unwrap();
        // The producer captured the result body, not the unary reply envelope.
        let bytes = [b"{\"result\":".as_slice(), &body, b"}"].concat();
        let value: Value = parse_envelope(OP_SESSION_READ, &bytes)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(value, captured, "{name}: raw runner transport");
        // A read page carries no `cut` fact; the note in the stored text is the
        // only trace of the cut there.
        assert!(
            !has_key(&captured, "cut"),
            "{name}: cut fact on a read page"
        );
        let rows = captured["messages"].as_array().unwrap();
        // Antigravity's pages are `gemini-steps` bodies, where a call and its
        // result are paired by the `functionCall` and `functionResponse` id; the
        // pages' own `tool_calls` facts are empty, so they aren't used here.
        let antigravity = name.starts_with("antigravity-");
        let call_id = rows
            .iter()
            .flat_map(|row| {
                if antigravity {
                    row["message"]["parts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|part| part["functionCall"]["id"].as_str())
                        .collect::<Vec<_>>()
                } else {
                    row["tool_calls"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|call| call["tool_call_id"].as_str().unwrap())
                        .collect()
                }
            })
            .collect::<Vec<_>>();
        let [call_id] = call_id[..] else {
            panic!("{name}: one tool call per page");
        };

        let page = contract_read_reply(value).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.ordinal)
                .collect::<Vec<_>>(),
            rows.iter()
                .map(|row| row["ordinal"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            "{name}: rows"
        );
        if antigravity {
            // The step kinds give the roles, and the prompt and the model's
            // text come through beside the call and its result.
            let texts = page
                .messages
                .iter()
                .map(|message| {
                    let text = message.parts.iter().find_map(|part| match part {
                        LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text }) => {
                            Some(text.as_str())
                        }
                        _ => None,
                    });
                    (message.role.as_str(), text)
                })
                .collect::<Vec<_>>();
            assert_eq!(
                texts,
                [
                    (
                        "user",
                        Some("ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.")
                    ),
                    ("assistant", Some("I will echo the sample text.")),
                    ("tool", None),
                    ("assistant", Some("The echo is complete.")),
                ],
                "{name}"
            );
        }
        let parts = page
            .messages
            .iter()
            .flat_map(|message| {
                message
                    .parts
                    .iter()
                    .enumerate()
                    .map(move |(index, part)| (message, index, part))
            })
            .collect::<Vec<_>>();
        let calls = parts
            .iter()
            .filter(|(message, index, part)| {
                matches!(part, LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { call_id: Some(id), .. }) if id == call_id)
                    && message.tool_call_ids.get(index).map(String::as_str) == Some(call_id)
            })
            .count();
        let results = parts
            .iter()
            .filter_map(|(message, index, part)| match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                    call_id: Some(id),
                    content,
                    is_error,
                }) if id == call_id
                    && message.tool_call_ids.get(index).map(String::as_str) == Some(call_id) =>
                {
                    Some((content, *is_error))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if calls != 1 || results.len() != 1 {
            problems.push(format!(
                "{name}: decoded {calls} call(s) and {} result(s) for {call_id}",
                results.len()
            ));
            continue;
        }
        let (content, is_error) = results[0];
        if is_error != failed_case(name) {
            problems.push(format!("{name}: error status {is_error}"));
        }
        match stored_text(content) {
            Some(text) => problems.extend(cut_text_problems(name, &text)),
            None => problems.push(format!("{name}: result content is not text")),
        }

        // The transcript readers built on the page see the same result.
        let outcomes = service_items::runner_tool_outcomes(&page.messages);
        let outcome = outcomes.values().collect::<Vec<_>>();
        if outcome.len() != 1 || outcome[0].is_error != is_error {
            problems.push(format!("{name}: transcript chip {outcome:?}"));
        }
        let matches = service_items::runner_transcript_matches(page.clone(), NOTE_START, 10);
        let matches = matches["messages"].as_array().unwrap();
        if matches.len() != 1 || matches[0]["matchingToolResultBytes"].as_u64().is_none() {
            problems.push(format!("{name}: note search found {}", matches.len()));
        }
        let canonical = read_snapshot_from_page(page).messages;
        let kept = canonical
            .iter()
            .flat_map(|message| &message.parts)
            .filter(|part| {
                matches!(part, CanonicalPart::ToolResult { call_id: Some(id), is_error: error, .. }
                    if id == call_id && *error == is_error)
            })
            .count();
        if kept != 1 {
            problems.push(format!("{name}: canonical snapshot kept {kept} result(s)"));
        }
    }
    assert_eq!(count, 22);
    assert!(problems.is_empty(), "{problems:#?}");
}
