//! Size limits for read-only results produced or relayed by core. Direct tools
//! owned by another module must enforce their own producer/runner limits.
use serde_json::{json, Value};

pub const READER_RESULT_BYTES: usize = 256 * 1024;

pub fn target(arguments: &Value) -> String {
    ["url", "filePath", "path", "target", "directory"]
        .into_iter()
        .find_map(|key| arguments.get(key).and_then(Value::as_str))
        .unwrap_or("bound read scope")
        .to_string()
}

fn note(tool: &str, target: &str, returned: usize, total: usize) -> String {
    format!("[reader result truncated: tool {tool}; target {target}; truncated at {returned} of {total} bytes ({} omitted); narrow with a line range or path; incomplete inspection]", total.saturating_sub(returned))
}

pub fn text(tool: &str, target: &str, value: String) -> String {
    if value.len() <= READER_RESULT_BYTES {
        return value;
    }
    let total = value.len();
    let mut end = READER_RESULT_BYTES
        .saturating_sub(note(tool, target, READER_RESULT_BYTES, total).len() + 64);
    end = end.min(total);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    // Prefer complete numbered source lines. If a single line is oversized,
    // explicitly mark its partial bytes so it cannot earn full-line credit.
    let partial = if let Some(line) = value[..end].rfind('\n') {
        end = line + 1;
        false
    } else {
        true
    };
    format!(
        "{}{}\n{}",
        &value[..end],
        if partial { " [line truncated]" } else { "" },
        note(tool, target, end, total)
    )
}

/// Clip values inside the content structure, never serialized JSON mid-byte.
/// Structural metadata and result kinds survive. A budget also bounds arrays
/// of small entries so a million short strings cannot evade the byte ceiling.
pub fn value(tool: &str, target: &str, mut result: Value) -> Value {
    let total = serde_json::to_vec(&result).map_or(0, |bytes| bytes.len());
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if total <= READER_RESULT_BYTES {
        return result;
    }
    let mut budget = READER_RESULT_BYTES / 2;
    let mut nodes = 2048;
    clip(&mut result, &mut budget, &mut nodes);
    let returned = serde_json::to_vec(&result).map_or(0, |bytes| bytes.len());
    let truncation = json!({"tool":tool,"target":target,"returnedBytes":returned,"totalBytes":total,"omittedBytes":total.saturating_sub(returned),"complete":false,"note":note(tool,target,returned,total)});
    if let Some(object) = result.as_object_mut() {
        object.insert("readerTruncation".into(), truncation);
        if let Some(content) = object.get_mut("content").and_then(Value::as_array_mut) {
            content.push(json!({"type":"text","text":note(tool,target,returned,total)}));
        }
        if object.contains_key("incomplete") {
            object.insert("incomplete".into(), Value::Bool(true));
        }
        // A returned prefix is not a complete whole-file inspection. Preserve
        // source positions but do not claim the original complete inventory.
        if object.contains_key("comments") || object.contains_key("snippets") {
            object.insert("completeInspection".into(), Value::Bool(false));
            if object.contains_key("comments") && !object.contains_key("extractionGaps") {
                object.insert("extractionGaps".into(), json!([]));
            }
            if let Some(gaps) = object
                .get_mut("extraction_gaps")
                .and_then(Value::as_array_mut)
            {
                gaps.push(note(tool, target, returned, total).into());
            }
            if let Some(gaps) = object
                .get_mut("extractionGaps")
                .and_then(Value::as_array_mut)
            {
                gaps.push(note(tool, target, returned, total).into());
            }
            for key in ["rendered_text", "package", "text"] {
                if let Some(text) = object.get(key).and_then(Value::as_str).map(str::to_owned) {
                    object.insert(
                        key.into(),
                        format!("{text}\n{}", note(tool, target, returned, total)).into(),
                    );
                }
            }
        }
    } else {
        result = json!({"content":result,"readerTruncation":truncation});
    }
    if serde_json::to_vec(&result).map_or(usize::MAX, |bytes| bytes.len()) > READER_RESULT_BYTES {
        return json!({"content":[{"type":"text","text":note(tool,target,0,total)}],"isError":is_error,"readerTruncation":{"complete":false,"tool":tool,"target":target,"returnedBytes":0,"totalBytes":total}});
    }
    result
}

fn clip(value: &mut Value, budget: &mut usize, nodes: &mut usize) {
    *nodes = nodes.saturating_sub(1);
    match value {
        Value::String(string) => {
            // Short discriminator/metadata strings must survive even after a
            // large sibling content field consumes the payload budget.
            if string.len() <= 256 {
                *budget = budget.saturating_sub(string.len());
                return;
            }
            let limit = (*budget).min(string.len());
            if limit < string.len() {
                let mut end = limit;
                while !string.is_char_boundary(end) {
                    end -= 1;
                }
                if let Some(line) = string[..end].rfind('\n') {
                    end = line + 1;
                }
                string.truncate(end);
                string.push_str(" [line truncated; incomplete reader result]");
            }
            *budget = budget.saturating_sub(string.len());
        }
        Value::Array(values) => {
            let mut kept = 0;
            for item in values.iter_mut() {
                if *nodes == 0 || *budget == 0 {
                    break;
                }
                clip(item, budget, nodes);
                kept += 1;
            }
            values.truncate(kept);
        }
        Value::Object(object) => {
            for item in object.values_mut() {
                clip(item, budget, nodes);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn oversized_envelope_keeps_valid_json_and_names_exact_tool_url_and_extent() {
        let original = json!({"content":[{"type":"text","text":"é source\n".repeat(1_500_000)}],"isError":false});
        let clipped = value("web_search", "https://example.test/source.json", original);
        let bytes = serde_json::to_vec(&clipped).unwrap();
        assert!(bytes.len() < READER_RESULT_BYTES);
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), clipped);
        assert_eq!(clipped["content"][0]["type"], "text");
        assert_eq!(clipped["isError"], false);
        assert_eq!(clipped["readerTruncation"]["tool"], "web_search");
        assert_eq!(
            clipped["readerTruncation"]["target"],
            "https://example.test/source.json"
        );
        assert!(
            clipped["readerTruncation"]["omittedBytes"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert_eq!(clipped["readerTruncation"]["complete"], false);
    }
    #[test]
    fn oversized_numbered_read_preserves_only_complete_returned_lines() {
        let original = (1..=10000)
            .map(|line| format!("{line}: {}\n", "source".repeat(20)))
            .collect::<String>();
        let clipped = text("git_history", "/worker/src/large.rs", original.clone());
        assert!(clipped.len() <= READER_RESULT_BYTES);
        assert!(clipped.contains("tool git_history; target /worker/src/large.rs"));
        assert!(clipped.contains(&format!("of {} bytes", original.len())));
        assert!(!clipped.contains("10000:"));
        let reads = crate::sidekick::lanes::reads::tests::tool_read(
            std::path::Path::new("/worker"),
            "git_history",
            json!({"op":"show","rev":"WORKTREE","path":"src/large.rs"}),
            &clipped,
        );
        let ranges = reads
            .iter()
            .flat_map(|read| read.ranges.iter().copied())
            .collect::<Vec<_>>();
        assert!(ranges.iter().any(|&(first, last)| first <= 1 && last >= 1));
        assert!(!ranges.iter().any(|&(_, last)| last == 10000));
        let single = text("read_json", "/worker/plan.json", "x".repeat(400000));
        assert!(single.contains("[line truncated]"));
    }
    #[test]
    fn uncut_result_is_identical_and_large_arrays_cannot_evade_the_ceiling() {
        let small = json!({"text":"source","complete":true});
        assert_eq!(value("read", "file.rs", small.clone()), small);
        let large = json!({"snippets":vec![json!({"text":"line"}); 100000],"incomplete":false});
        let clipped = value("gather.context", "/repo", large);
        assert!(serde_json::to_vec(&clipped).unwrap().len() < READER_RESULT_BYTES);
        assert_eq!(clipped["incomplete"], true);
        assert_eq!(clipped["completeInspection"], false);
    }
}
