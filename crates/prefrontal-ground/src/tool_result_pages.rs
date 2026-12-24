//! Byte accounting and lossless pages for core-owned tool results.

use cortexkit_role_tool_provider::result::{
    legacy_model_visible_bytes, legacy_model_visible_lines, ToolResult,
};
use serde::Deserialize;
use serde_json::{json, Value};

/// The producer chooses the presentation kind; source text never supplies tool metadata.
#[derive(Clone, Debug, PartialEq)]
pub enum ReaderOutcome {
    Text(String),
    Page(Value),
    Record { text: String, structured: Value },
}

impl From<String> for ReaderOutcome {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

pub fn reader_result(outcome: ReaderOutcome, error_code: Option<&str>) -> Value {
    match outcome {
        ReaderOutcome::Text(text) => {
            let code = error_code.map(|fallback| text_code(&text).unwrap_or(fallback).to_owned());
            result(text, code.as_deref(), None)
        }
        ReaderOutcome::Page(page) => result(page_text(&page), error_code, Some(page)),
        ReaderOutcome::Record { text, structured } => {
            let code = error_code
                .map(|fallback| structured["code"].as_str().unwrap_or(fallback).to_owned());
            result(text, code.as_deref(), Some(structured))
        }
    }
}

/// Some older internal APIs carry a named refusal as `code: message` text.
pub fn text_code(text: &str) -> Option<&str> {
    let (code, _) = text.split_once(": ")?;
    (code.starts_with(|c: char| c.is_ascii_lowercase())
        && !code.ends_with('_')
        && !code.contains("__")
        && code
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
    .then_some(code)
}

/// An error's code determines its error flag, so neither half of the result
/// contract can be omitted by a caller. Successful records may still have a
/// domain-specific `code` field without becoming tool errors.
pub fn result(text: String, error_code: Option<&str>, mut structured: Option<Value>) -> Value {
    let mut result = json!({
        "content": [{"type": "text", "text": text}],
        "isError": error_code.is_some(),
    });
    if let Some(code) = error_code {
        let code = structured
            .as_ref()
            .and_then(|value| value["code"].as_str())
            .unwrap_or(code)
            .to_owned();
        // Management refusals such as notice.not_a_head use dotted namespaces;
        // the tool-result contract uses snake_case. Keep the original for
        // callers that also consume the management representation.
        let normalized = code.replace('.', "_");
        if normalized != code {
            structured.get_or_insert_with(|| json!({}))["code"] = json!(code);
        }
        result["errorCode"] = json!(normalized);
    }
    if let Some(structured) = structured {
        result["structuredContent"] = structured;
    }
    result
}

/// Carried by a page that holds only part of one oversized entry or line.
pub const FRAGMENT_NOTE: &str = "This page holds part of one entry or line that is too large for a single page; the rest is on the next page. Join the pages' text exactly as given, with nothing between them.";

/// Follows a page that has more after it; the next line holds the exact arguments.
pub const MORE_NOTICE: &str = "[More remains. To read it, call this tool again with the arguments on the next line. Join the pages' text in order, with nothing between them.]";

/// The model reads the page's own text, then the page's fragment note in
/// brackets, then `MORE_NOTICE` and the next call's arguments.
pub fn page_text(page: &Value) -> String {
    let mut text = page["text"].as_str().unwrap_or_default().to_owned();
    if let Some(note) = page["fragment_note"].as_str() {
        text.push_str(&format!("\n[{note}]\n"));
    }
    if !page["next"].is_null() {
        text.push('\n');
        text.push_str(MORE_NOTICE);
        text.push('\n');
        text.push_str(&page["next"].to_string());
    }
    text
}

/// Render core-owned records without JSON quoting the prose or code they hold.
/// Field names and scalar values remain visible; programs use the original value.
pub fn data_text(value: &Value) -> String {
    fn append(value: &Value, indent: usize, out: &mut String) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    out.push_str(&"  ".repeat(indent));
                    out.push_str(key);
                    out.push(':');
                    if value.is_object() || value.is_array() {
                        out.push('\n');
                        append(value, indent + 1, out);
                    } else {
                        out.push(' ');
                        append(value, indent, out);
                    }
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    out.push_str(&format!("{}[{}]\n", "  ".repeat(indent), index + 1));
                    append(item, indent + 1, out);
                }
            }
            Value::String(text) => {
                out.push_str(text);
                out.push('\n');
            }
            scalar => {
                out.push_str(&scalar.to_string());
                out.push('\n');
            }
        }
    }
    let mut text = String::new();
    append(value, 0, &mut text);
    if text.is_empty() {
        text.push_str("The result is empty.\n");
    }
    text
}

pub use cortexkit_role_tool_provider::result::{
    text_lines, MAX_MODEL_VISIBLE_BYTES, MAX_MODEL_VISIBLE_LINES,
};
// Leave space for the caller's tool envelope and short rendering headers.
pub const PAGE_BYTES: usize = MAX_MODEL_VISIBLE_BYTES - 1024;

pub fn model_visible_bytes(result: &Value) -> usize {
    result_size(result).0
}

pub fn model_visible_lines(result: &Value) -> usize {
    result_size(result).1
}

fn result_size(body: &Value) -> (usize, usize) {
    use cortexkit_role_tool_provider::result::{model_visible_bytes, model_visible_lines};
    if let Ok(result) = ToolResult::deserialize(body) {
        (model_visible_bytes(&result), model_visible_lines(&result))
    } else if let Some(message) = body.get("message").filter(|message| message.is_string()) {
        (
            legacy_model_visible_bytes(message),
            legacy_model_visible_lines(message),
        )
    } else {
        (
            legacy_model_visible_bytes(body),
            legacy_model_visible_lines(body),
        )
    }
}

pub fn fits_result(result: &Value, budget: usize) -> bool {
    let (bytes, lines) = result_size(result);
    bytes <= budget.min(MAX_MODEL_VISIBLE_BYTES) && lines <= MAX_MODEL_VISIBLE_LINES
}

pub fn fits_legacy(body: &Value, budget: usize) -> bool {
    legacy_model_visible_bytes(body) <= budget.min(MAX_MODEL_VISIBLE_BYTES)
        && legacy_model_visible_lines(body) <= MAX_MODEL_VISIBLE_LINES
}

pub fn fits(text: &str, budget: usize) -> bool {
    fits_text(text, budget, MAX_MODEL_VISIBLE_LINES)
}

pub fn fits_text(text: &str, bytes: usize, lines: usize) -> bool {
    // A decoded text part counts its UTF-8 bytes, without JSON escaping.
    text.len() <= bytes.min(MAX_MODEL_VISIBLE_BYTES)
        && text_lines(text) <= lines.min(MAX_MODEL_VISIBLE_LINES)
}

pub fn offset(args: &Value) -> Result<usize, String> {
    match args.get("offset") {
        None => Ok(0),
        Some(value) => value.as_u64().and_then(|v| usize::try_from(v).ok()).ok_or_else(||
            "offset must be the next_offset of the previous page: a whole number of bytes, 0 or more".into()),
    }
}

pub fn offset_schema() -> Value {
    json!({"type":"integer", "minimum":0, "description":"Byte offset to continue from, copied from the previous page's continuation."})
}

/// Choose an end index without changing the caller's cursor (a character or
/// line number). Test the entire rendered page, including its continuation.
pub fn fit_indexed_page(
    start: usize,
    end: usize,
    budget: (usize, usize),
    render: impl Fn(usize) -> String,
) -> Option<String> {
    let fits = |text: &str| fits_text(text, budget.0, budget.1);
    let last = render(end);
    if fits(&last) {
        return Some(last);
    }
    let mut low = start;
    let mut high = end.saturating_sub(1);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(&render(mid)) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    (low > start).then(|| render(low))
}

/// Page a presentation, not its source data. Each reply is valid JSON; joining
/// its `text` fields recovers the original presentation byte for byte. Prefer
/// supplied entry boundaries, then lines. A single oversized entry or line
/// must be fragmented at a UTF-8 boundary to remain both bounded and lossless.
pub fn page(
    text: &str,
    offset: usize,
    entries: &[usize],
    budget: usize,
    next: impl Fn(usize) -> Value,
) -> Result<Value, String> {
    page_with_source(text, offset, entries, budget, Value::Null, next)
}

pub fn page_with_source(
    text: &str,
    offset: usize,
    entries: &[usize],
    budget: usize,
    source: Value,
    next: impl Fn(usize) -> Value,
) -> Result<Value, String> {
    page_with_budget(
        text,
        offset,
        entries,
        (budget, MAX_MODEL_VISIBLE_LINES),
        source,
        next,
    )
}

pub fn page_with_budget(
    text: &str,
    offset: usize,
    entries: &[usize],
    (bytes, lines): (usize, usize),
    source: Value,
    next: impl Fn(usize) -> Value,
) -> Result<Value, String> {
    page_fitting(text, offset, entries, source, next, |page| {
        fits_text(&page_text(page), bytes, lines)
    })
}

/// Page the original presentation, checking the caller's final envelope for fit.
pub fn page_fitting(
    text: &str,
    offset: usize,
    entries: &[usize],
    source: Value,
    next: impl Fn(usize) -> Value,
    fits: impl Fn(&Value) -> bool,
) -> Result<Value, String> {
    if offset > text.len() || !text.is_char_boundary(offset) {
        return Err(
            "this offset doesn't start a page; call again with the previous page's next as the arguments"
                .into(),
        );
    }
    let preceding_lines = text[..offset].bytes().filter(|b| *b == b'\n').count();
    let starts_in_line = offset > 0 && !text[..offset].ends_with('\n');
    let make = |end: usize| {
        let more = end < text.len();
        let entry_fragment = !entries.is_empty()
            && ((offset > 0 && !entries.contains(&offset)) || (more && !entries.contains(&end)));
        let line_fragment = starts_in_line || (more && !text[..end].ends_with('\n'));
        json!({
            "offset": offset,
            "next_offset": more.then_some(end),
            "total_bytes": text.len(),
            "start_line": preceding_lines + 1,
            "end_line": if end == offset {
                preceding_lines + 1
            } else {
                preceding_lines + text_lines(&text[offset..end])
            },
            "line_fragment": line_fragment,
            "entry_fragment": entry_fragment,
            "fragment_note": (entry_fragment || line_fragment).then_some(FRAGMENT_NOTE),
            "text": &text[offset..end],
            "source": source,
            "next": more.then(|| next(end)),
            "note": if more { Some("More remains. next says how to get it: either the arguments for calling the same tool again, or read_saved_path, a file that holds the whole result. Join the pages' text in order, with nothing between them.") } else { None },
        })
    };
    let page_fits = |end| fits(&make(end));
    // The final page has no continuation, so check it before searching the
    // prefixes that do. Otherwise a final page that fits could be split early.
    let byte_end = offset.saturating_add(MAX_MODEL_VISIBLE_BYTES);
    if text.len() <= byte_end && page_fits(text.len()) {
        return Ok(make(text.len()));
    }
    let mut low = offset;
    let mut high = text
        .floor_char_boundary(text.len().saturating_sub(1).min(byte_end))
        .max(offset);
    while low < high {
        let mut middle = low + (high - low).div_ceil(2);
        while !text.is_char_boundary(middle) {
            middle -= 1;
        }
        if middle == low {
            middle = text[low..]
                .char_indices()
                .nth(1)
                .map_or(text.len(), |(i, _)| low + i);
        }
        if page_fits(middle) {
            low = middle;
        } else {
            high = middle - 1;
            while !text.is_char_boundary(high) {
                high -= 1;
            }
        }
    }
    let mut end = low;
    if end < text.len() {
        if let Some(boundary) = entries
            .iter()
            .copied()
            .filter(|i| *i > offset && *i <= end)
            .max()
        {
            end = boundary;
        } else if let Some(line) = text[offset..end].rfind('\n') {
            end = offset + line + 1;
        }
    }
    // A boundary can change fragment metadata. Recheck the finished page,
    // retreating along safe boundaries if that metadata costs more bytes.
    while end > offset && !page_fits(end) {
        let before = text[offset..end]
            .char_indices()
            .last()
            .map_or(offset, |(i, _)| offset + i);
        end = entries
            .iter()
            .rev()
            .copied()
            .find(|i| *i > offset && *i < end)
            .or_else(|| text[offset..before].rfind('\n').map(|i| offset + i + 1))
            .unwrap_or(before);
    }
    if end == offset && offset < text.len() || !page_fits(end) {
        return Err(
            "this result can't be split into pages small enough to return; narrow the request"
                .into(),
        );
    }
    Ok(make(end))
}

pub fn render(
    text: &str,
    offset: usize,
    entries: &[usize],
    next: impl Fn(usize) -> Value,
) -> Result<ReaderOutcome, String> {
    if offset == 0 && fits(text, MAX_MODEL_VISIBLE_BYTES) {
        return Ok(ReaderOutcome::Text(text.to_owned()));
    }
    page(text, offset, entries, MAX_MODEL_VISIBLE_BYTES, next).map(ReaderOutcome::Page)
}

// These tools return caller-owned data, where JSON is a legitimate rendering.
pub const JSON_DATA_TOOLS: &[&str] = &["bash", "read", "read_json", "codemode", "todowrite"];

pub const MIN_DUMP_BYTES: usize = 200;

/// A provider error shown to the model as one JSON object carries its readable
/// message at the top level (`code` plus a non-empty `message`, with or without
/// `outcome`). It is an error reply the model can read, not an unreadable dump.
fn is_provider_error_envelope(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    object
        .get("code")
        .and_then(Value::as_str)
        .is_some_and(|code| !code.is_empty())
        && object
            .get("message")
            .and_then(Value::as_str)
            .is_some_and(|message| !message.trim().is_empty())
}

/// BROCA's tool-result intake uses the same rule as core's diagnostics collector;
/// keep the allowlist, byte floor and whole-JSON test alike in both programs.
pub fn is_json_dump(tool: &str, text: &str) -> bool {
    let text = text.trim();
    !JSON_DATA_TOOLS.contains(&tool)
        && text.len() >= MIN_DUMP_BYTES
        && serde_json::from_str::<Value>(text).is_ok_and(|value| match value {
            Value::Object(_) => !is_provider_error_envelope(&value),
            Value::Array(_) => true,
            Value::String(inner) => {
                serde_json::from_str::<Value>(&inner).is_ok_and(|inner| match &inner {
                    Value::Object(_) => !is_provider_error_envelope(&inner),
                    Value::Array(_) => true,
                    _ => false,
                })
            }
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    #[test]
    fn core_tool_result_codes_match_provider_contract() {
        for code in ["ask_not_owner", "notice.not_a_head", "web_search_refused"] {
            let reply = super::result(
                "refused".into(),
                Some(code),
                Some(serde_json::json!({"code": code})),
            );
            let result: cortexkit_role_tool_provider::result::ToolResult =
                serde_json::from_value(reply.clone()).unwrap();
            cortexkit_role_tool_provider::result::validate(&result).unwrap();
            assert_eq!(reply["errorCode"], code.replace('.', "_"));
            assert_eq!(reply["structuredContent"]["code"], code);
        }
        let success = super::result(
            "done".into(),
            None,
            Some(serde_json::json!({"code": "domain_code"})),
        );
        let result: cortexkit_role_tool_provider::result::ToolResult =
            serde_json::from_value(success.clone()).unwrap();
        cortexkit_role_tool_provider::result::validate(&result).unwrap();
        assert_eq!(success["isError"], false);
        assert!(success.get("errorCode").is_none());
    }

    #[test]
    fn reader_source_tool_reply_json_is_plain_text() {
        source_json_is_plain_text(
            r#"{"content":[{"type":"text","text":"x"}],"isError":true,"structuredContent":{}}"#,
        );
    }

    #[test]
    fn reader_source_page_json_is_plain_text() {
        source_json_is_plain_text(
            r#"{"offset":0,"total_bytes":10,"text":"x","next_offset":1,"next":{"offset":1}}"#,
        );
    }

    fn source_json_is_plain_text(text: &str) {
        let reply = super::reader_result(super::ReaderOutcome::Text(text.to_owned()), None);
        assert_eq!(reply["isError"], false);
        assert_eq!(reply["content"][0]["text"], text);
        assert!(reply.get("structuredContent").is_none());
    }
    use super::*;

    #[test]
    fn pager_decisions_match_published_model_visible_size_vectors() {
        let vectors: Value =
            serde_json::from_str(cortexkit_role_tool_provider::vectors::MODEL_VISIBLE_SIZE_JSON)
                .unwrap();
        assert_eq!(vectors["limit"], MAX_MODEL_VISIBLE_BYTES);
        assert_eq!(vectors["line_limit"], MAX_MODEL_VISIBLE_LINES);
        for case in vectors["results"].as_array().unwrap() {
            let result = &case["result"];
            let bytes = case["bytes"].as_u64().unwrap() as usize;
            assert_eq!(model_visible_bytes(result), bytes, "{}", case["name"]);
            assert_eq!(
                model_visible_lines(result),
                case["lines"].as_u64().unwrap() as usize,
                "{}",
                case["name"]
            );
            assert!(fits_result(result, bytes), "{}", case["name"]);
        }
        for case in vectors["legacy"].as_array().unwrap() {
            let bytes = case["bytes"].as_u64().unwrap() as usize;
            assert_eq!(
                legacy_model_visible_bytes(&case["body"]),
                bytes,
                "{}",
                case["name"]
            );
            assert_eq!(
                legacy_model_visible_lines(&case["body"]),
                case["lines"].as_u64().unwrap() as usize,
                "{}",
                case["name"]
            );
            assert!(fits_legacy(&case["body"], bytes), "{}", case["name"]);
        }
        for case in vectors["boundary"].as_array().unwrap() {
            let text = case["text_unit"]
                .as_str()
                .unwrap()
                .repeat(case["repeat"].as_u64().unwrap() as usize);
            let result = json!({"content":[{"type":"text", "text":text}]});
            let bytes = case["bytes"].as_u64().unwrap() as usize;
            assert_eq!(model_visible_bytes(&result), bytes, "{}", case["name"]);
            assert_eq!(
                model_visible_lines(&result),
                case["lines"].as_u64().unwrap() as usize,
                "{}",
                case["name"]
            );
            assert_eq!(
                legacy_model_visible_bytes(&Value::String(text.clone())),
                bytes,
                "{}",
                case["name"]
            );
            let expected = !case["over"].as_bool().unwrap();
            assert_eq!(
                fits(&text, MAX_MODEL_VISIBLE_BYTES),
                expected,
                "{}",
                case["name"]
            );
            assert_eq!(
                fits_result(&result, MAX_MODEL_VISIBLE_BYTES),
                expected,
                "{}",
                case["name"]
            );
        }
    }

    #[test]
    fn unknown_content_uses_canonical_json_and_refusals_count_only_the_message() {
        let part = json!({"type":"note", "a":1e21, "b":0.1, "c":-0.0});
        let canonical = r#"{"a":1e+21,"b":0.1,"c":0,"type":"note"}"#;
        assert_eq!(
            model_visible_bytes(&json!({"content":[part]})),
            canonical.len()
        );
        assert_eq!(
            model_visible_bytes(&json!({"code":"error", "message":"é"})),
            2
        );
    }

    #[test]
    fn pages_preserve_escaped_unicode_and_oversized_lines() {
        let text = format!("{}\n{}\n", "é\"\\".repeat(40_000), "line\n".repeat(30_000));
        let mut offset = 0;
        let mut joined = String::new();
        loop {
            let page = page(&text, offset, &[], PAGE_BYTES, |n| json!({"offset":n})).unwrap();
            assert!(fits(&page_text(&page), PAGE_BYTES));
            joined.push_str(page["text"].as_str().unwrap());
            let Some(next) = page["next_offset"].as_u64() else {
                break;
            };
            assert!(next as usize > offset);
            offset = next as usize;
        }
        assert_eq!(joined, text);
    }

    #[test]
    fn page_bounds_count_rendered_continuation_for_both_limits() {
        for text in ["x\n".repeat(2001), "é".repeat(25_601)] {
            let mut offset = 0;
            let mut joined = String::new();
            loop {
                let page = page(
                    &text,
                    offset,
                    &[],
                    MAX_MODEL_VISIBLE_BYTES,
                    |n| json!({"offset": n}),
                )
                .unwrap();
                let rendered = page_text(&page);
                assert!(fits(&rendered, MAX_MODEL_VISIBLE_BYTES));
                joined.push_str(page["text"].as_str().unwrap());
                let Some(next) = page["next"]["offset"].as_u64() else {
                    assert_ne!(offset, 0);
                    break;
                };
                assert!(rendered.ends_with(&format!("{MORE_NOTICE}\n{{\"offset\":{next}}}")));
                assert!(next as usize > offset);
                offset = next as usize;
            }
            assert_eq!(joined, text);
        }
    }

    #[test]
    fn presentation_line_numbers_are_inclusive_and_offsets_are_validated() {
        let text = "é\nsecond\nthird";
        let first = page(text, 0, &[], PAGE_BYTES, |n| json!({"offset":n})).unwrap();
        assert_eq!(first["start_line"], 1);
        assert_eq!(first["end_line"], 3);
        let tail = page(text, "é\n".len(), &[], PAGE_BYTES, |n| json!({"offset":n})).unwrap();
        assert_eq!(tail["start_line"], 2);
        assert_eq!(tail["end_line"], 3);
        let ended = page("one\ntwo\n", 0, &[], PAGE_BYTES, |n| json!({"offset":n})).unwrap();
        assert_eq!(ended["end_line"], 2);
        assert!(page(text, 1, &[], PAGE_BYTES, |_| Value::Null).is_err());
        assert!(page(text, text.len() + 1, &[], PAGE_BYTES, |_| Value::Null).is_err());
    }
}
