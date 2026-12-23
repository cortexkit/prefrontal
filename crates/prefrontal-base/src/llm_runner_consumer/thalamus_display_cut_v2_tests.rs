//! Third-Party Harnesses' second display sample set for results the runner cut
//! (`test-vectors/synthetic-readers-v1/thalamus-reader-checks/display-cut-v2`). Besides what the first
//! set pins, it checks what changed: the runner's note starts its own line, a
//! single byte or line is counted in the singular, Claude Code's failed results
//! are cut to its own 11,024-unit limit and keep their `cut` fact, and a refusal
//! too long for that limit keeps the fixed fallback message.

use super::parse_envelope;
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::{display::DisplayPage, wire::read_reply};
use serde_json::{json, Value};
use std::path::Path;

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/synthetic-readers-v1/thalamus-reader-checks/display-cut-v2"
);
const HISTORY: &str = "session.history";
pub(super) const NOTE_START: &str = "[The runner cut this result: ";
/// Claude Code shortens a failed text-only result past this many UTF-16 units.
pub(super) const CLAUDE_CODE_ERROR_LIMIT: usize = 11_024;
/// The message a refusal gets when no cut of its own message fits the limit.
pub(super) const FALLBACK: &str = "The tool's error message was too long to show.";

fn sample(name: &str) -> Vec<u8> {
    std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn pages(manifest: &str) -> impl Iterator<Item = &str> {
    manifest
        .lines()
        .map(|line| line.split_once("  ").unwrap().1)
        .filter(|name| name.ends_with(".json"))
}

/// The note the runner appends, as the samples' producer words it.
pub(super) fn note(lines: u64, bytes: u64) -> String {
    let (line_word, verb) = if lines == 1 {
        ("line", "was")
    } else {
        ("lines", "were")
    };
    let byte_word = if bytes == 1 { "byte" } else { "bytes" };
    format!("{NOTE_START}{lines} more {line_word} ({bytes} {byte_word}) {verb} left out.]")
}

/// What the runner's cut left out in each case, as (lines, bytes).
pub(super) fn case_cut(name: &str) -> (u64, u64) {
    [
        ("-bytes-", (0, 1)),
        ("-lines-", (1, 3)),
        ("-error-", (0, 18_800)),
        ("-failed-11025-", (0, 71)),
        ("-failed-20000-", (0, 9_048)),
        ("-refusal-", (2_225, 15_575)),
        ("-fallback-", (1, 3_000)),
    ]
    .into_iter()
    .find(|(case, _)| name.contains(case))
    .unwrap_or_else(|| panic!("{name}: unknown case"))
    .1
}

pub(super) fn failed_case(name: &str) -> bool {
    ["-error-", "-failed-", "-refusal-", "-fallback-"]
        .iter()
        .any(|case| name.contains(case))
}

/// The text just before the note. Where the kept text ends a line (`lines`) the
/// note follows it directly; otherwise the runner starts the note with `\n`, and
/// a host that joins parts with `\n` itself (OpenCode 2's stored error message,
/// Antigravity, Claude Code's failed text) leaves a blank line before it.
pub(super) fn text_before_note(name: &str) -> &'static str {
    let joined = name.contains("antigravity-")
        || name.contains("opencode2-error-")
        || name.contains("-failed-");
    if name.contains("-lines-") {
        "a\r\n"
    } else if name.contains("-refusal-") {
        "d\n"
    } else if name.contains("-fallback-") {
        "show.\n"
    } else if name.contains("-failed-") {
        "a\n\n"
    } else if name.contains("-bytes-") {
        if joined {
            "x\n\n"
        } else {
            "x\n"
        }
    } else if joined {
        "z\n\n"
    } else {
        "z\n"
    }
}

/// Check the text a reader serves for one cut result and return the problems.
/// Claude Code's refusals carry the note inside the JSON message it received.
pub(super) fn cut_text_problems(name: &str, text: &str) -> Vec<String> {
    let (lines, bytes) = case_cut(name);
    let expected_note = note(lines, bytes);
    let mut problems = Vec::new();
    let mut check = |ok: bool, what: &str| {
        if !ok {
            problems.push(format!("{name}: {what}"));
        }
    };
    let refusal = name.contains("-refusal-") || name.contains("-fallback-");
    let body: Value = if refusal {
        serde_json::from_str(text).unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    let noted = if refusal {
        check(body["code"] == "echo_refused", "refusal code");
        check(body["outcome"] == "provider_error", "refusal outcome");
        body["message"].as_str().unwrap_or_default()
    } else {
        text
    };
    check(noted.matches(NOTE_START).count() == 1, "one note");
    check(noted.ends_with(&expected_note), "note words and place");
    let before = noted.strip_suffix(&expected_note).unwrap_or_default();
    check(
        before.ends_with(text_before_note(name)),
        "note on its own line",
    );
    if name.contains("-failed-") {
        let original: u64 = if name.contains("-11025-") {
            11_025
        } else {
            20_000
        };
        let kept = before.strip_suffix("\n\n").unwrap_or_default();
        check(kept.bytes().all(|byte| byte == b'a'), "kept failed text");
        check(kept.len() as u64 + bytes == original, "kept plus omitted");
        check(
            text.encode_utf16().count() == CLAUDE_CODE_ERROR_LIMIT,
            "failed result fills Claude Code's limit",
        );
    }
    if name.contains("-refusal-") {
        let line = "ab\"c\u{7}d\n";
        check(
            before == line.repeat(3_000 - lines as usize),
            "kept refusal",
        );
        check(
            body["detail"] == json!({"raw": "tab\there"}),
            "refusal detail",
        );
        check(
            text.encode_utf16().count() <= CLAUDE_CODE_ERROR_LIMIT,
            "refusal fits Claude Code's limit",
        );
    }
    if name.contains("-fallback-") {
        check(before == format!("{FALLBACK}\n"), "fallback message");
        check(body["detail"].is_null(), "fallback drops the detail");
    }
    problems
}

fn result_parts(page: &Value) -> Vec<(&Value, usize, &Value)> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["row"]["parts"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .filter(|(_, part)| part["type"] == "tool_result")
                .map(move |(index, part)| (entry, index, part))
        })
        .collect()
}

fn call_name<'a>(page: &'a Value, call_id: &Value) -> &'a str {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["row"]["parts"].as_array().unwrap())
        .find(|part| part["type"] == "tool_call" && &part["tool_call_id"] == call_id)
        .and_then(|part| part["name"].as_str())
        .expect("the result's call is on the page")
}

fn envelope(body: &[u8]) -> Vec<u8> {
    // The producer captured the result body, not the unary reply envelope.
    [b"{\"result\":".as_slice(), body, b"}"].concat()
}

#[test]
fn sample_integrity() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;

    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "7124778cab639e391b19701e7eaa2a3cc0f5153f795023595c22a19e009a9c08"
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
    assert_eq!(names.len(), 81);
}

#[test]
fn display_projection_keeps_every_result_its_cut_and_the_note_on_its_own_line() {
    let manifest = String::from_utf8(sample("SHA256SUMS")).unwrap();
    let mut problems = Vec::new();
    let mut count = 0;
    for name in pages(&manifest) {
        count += 1;
        let body = sample(name);
        let captured: Value = serde_json::from_slice(&body).unwrap();
        let bytes = envelope(&body);
        let wire: Value = read_reply(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(wire, captured, "{name}: raw runner transport");
        let typed: DisplayPage =
            parse_envelope(HISTORY, &bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        let projected = serde_json::to_value(typed).unwrap();
        assert_eq!(
            projected["messages"].as_array().unwrap().len(),
            captured["messages"].as_array().unwrap().len(),
            "{name}: row count"
        );
        let [(entry, index, result)] = result_parts(&captured).try_into().unwrap();
        let [(projected_entry, projected_index, part)] =
            result_parts(&projected).try_into().unwrap();
        assert_eq!(projected_entry["ordinal"], entry["ordinal"], "{name}");
        assert_eq!(projected_index, index, "{name}");
        // The typed decoder keeps the whole part: content, error status, preview
        // mark and the `cut` fact.
        assert_eq!(part, result, "{name}: projected result part");

        let on = name.starts_with("on-");
        let preview = name.contains("-bytes-")
            && name.ends_with("-limited.json")
            && !name.contains("antigravity-");
        let expected_cut = on.then(|| {
            let (lines, bytes) = case_cut(name);
            json!({"lines_omitted": lines, "bytes_omitted": bytes})
        });
        assert_eq!(part.get("cut"), expected_cut.as_ref(), "{name}: cut fact");
        assert_eq!(
            part["is_error"].as_bool().unwrap_or(false),
            failed_case(name),
            "{name}: error status"
        );
        assert_eq!(
            part["truncated"].as_bool().unwrap_or(false),
            preview,
            "{name}: preview status"
        );
        let text = part["content"].as_str().unwrap();
        if !on || preview {
            assert!(!text.contains(NOTE_START), "{name}: no note");
            if preview {
                assert_eq!(text, "x".repeat(16_384), "{name}: preview text");
            }
        } else {
            problems.extend(cut_text_problems(name, text));
        }
        if name.starts_with("off-claude-code-failed-11024-") {
            assert_eq!(text, "a".repeat(CLAUDE_CODE_ERROR_LIMIT), "{name}");
        }
        if name.starts_with("off-claude-code-failed-11025-") {
            // With the cut off, Claude Code shortens the result itself.
            assert!(
                text.encode_utf16().count() < CLAUDE_CODE_ERROR_LIMIT,
                "{name}"
            );
        }
    }
    assert_eq!(count, 80);
    assert!(problems.is_empty(), "{problems:#?}");
}

struct HistoryPort(Vec<u8>);

#[async_trait::async_trait]
impl RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, HISTORY);
        assert_eq!(params["form"], "display");
        assert_eq!(params["from_ordinal"], 1);
        Ok(read_reply(&self.0).unwrap())
    }
}

#[tokio::test]
async fn diagnostics_pair_each_result_with_its_call_and_keep_the_served_text() {
    let manifest = String::from_utf8(sample("SHA256SUMS")).unwrap();
    for name in pages(&manifest) {
        let body = sample(name);
        let captured: Value = serde_json::from_slice(&body).unwrap();
        let [(entry, index, result)] = result_parts(&captured).try_into().unwrap();
        let port = HistoryPort(envelope(&body));
        let scan = RunnerSource {
            session_id: name.into(),
            source_key: name.into(),
            port: &port,
            max_bytes: 256 * 1024,
        }
        .scan(json!({"next_ordinal": 1}), 16)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));

        assert_eq!(scan.rows.len(), 1, "{name}: diagnostics result count");
        let row = &scan.rows[0];
        let mid = entry["mid"].as_str().unwrap();
        assert_eq!(row.id, format!("{mid}:{index}"), "{name}");
        assert_eq!(
            row.tool,
            call_name(&captured, &result["tool_call_id"]),
            "{name}"
        );
        assert_eq!(row.text, result["content"].as_str().unwrap(), "{name}");
        assert_eq!(row.time_ms, entry["written_at"].as_i64().unwrap(), "{name}");
        let last = captured["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(
            scan.cursor["next_ordinal"],
            last["ordinal"].as_u64().unwrap() + 1,
            "{name}"
        );
        assert_eq!(scan.cursor["calls"], json!({}), "{name}");
        assert!(!scan.reset, "{name}");
    }
}
