use serde_json::Value;

/// Maximum number of Unicode scalar values included in agent-facing host failure detail.
pub const MAX_RENDERED_FAILURE_DETAIL_CHARS: usize = 400;
/// Explicitly disclose when a failure detail does not fit in an agent-facing wake.
pub const FAILURE_DETAIL_TRUNCATION_MARKER: &str = "... [detail truncated]";

/// Render host failure text for an agent-facing surface without changing the stored evidence.
///
/// Host errors may contain stack frames that are useful for operator forensics but consume an
/// agent's wake context. This function removes only recognizable frames, collapses remaining
/// whitespace into one line, and preserves the original text at the caller's storage boundary.
pub fn render_failure_detail(raw: &str) -> String {
    // Core's internal-document refusals list the rules and affected paths. A
    // host stack-trace limit would hide the files the owner needs to fix.
    if raw.starts_with("internal_doc_input_refused:") {
        return raw.to_owned();
    }
    let collapsed = raw
        .lines()
        .filter_map(failure_detail_line_without_stack_frame)
        .flat_map(str::split_whitespace)
        .collect::<Vec<_>>()
        .join(" ");
    let rendered = repeated_error_class(&collapsed)
        .map(|class| format!("{class}: no further detail from host"))
        .unwrap_or(collapsed);
    if rendered.chars().count() <= MAX_RENDERED_FAILURE_DETAIL_CHARS {
        return rendered;
    }

    let prefix_len = MAX_RENDERED_FAILURE_DETAIL_CHARS
        .saturating_sub(FAILURE_DETAIL_TRUNCATION_MARKER.chars().count());
    let prefix = rendered.chars().take(prefix_len).collect::<String>();
    format!("{prefix}{FAILURE_DETAIL_TRUNCATION_MARKER}")
}

/// Clone a projection and sanitize every field whose name carries failure prose.
/// The caller keeps the stored value unchanged and exposes only the rendered clone.
pub fn render_failure_fields(value: &Value) -> Value {
    let mut rendered = value.clone();
    sanitize_failure_fields(&mut rendered);
    rendered
}

fn sanitize_failure_fields(value: &mut Value) {
    match value {
        Value::Array(entries) => {
            for entry in entries {
                sanitize_failure_fields(entry);
            }
        }
        Value::Object(fields) => {
            for (field, field_value) in fields {
                if matches!(
                    field.as_str(),
                    "detail"
                        | "error"
                        | "errorJson"
                        | "failure_detail"
                        | "failureDetail"
                        | "failure_reason"
                        | "failureReason"
                        | "last_error"
                        | "lastError"
                        | "message"
                        | "reason"
                        | "terminal_reason"
                        | "terminalReason"
                ) {
                    if let Some(text) = field_value.as_str() {
                        *field_value = Value::String(render_failure_detail(text));
                    } else {
                        sanitize_failure_fields(field_value);
                    }
                } else {
                    sanitize_failure_fields(field_value);
                }
            }
        }
        _ => {}
    }
}

/// Remove only stack-shaped lines so prose such as "resets at 03:00" remains readable.
fn failure_detail_line_without_stack_frame(line: &str) -> Option<&str> {
    let trimmed = line.trim();
    if leading_stack_frame(trimmed) {
        return None;
    }

    // Bun can place its first frame on the error line itself. Preserve the error before the
    // preceding ` at ` token, but drop the `$bunfs`/native frame tail.
    let frame_start = ["$bunfs/", "$native/"]
        .iter()
        .filter_map(|marker| line.match_indices(marker).map(|(start, _)| start).next())
        .min();
    let Some(frame_start) = frame_start else {
        return Some(line);
    };
    let prefix = line[..frame_start]
        .rfind(" at ")
        .map(|frame_start| &line[..frame_start])
        .unwrap_or("")
        .trim_end();
    (!prefix.is_empty()).then_some(prefix)
}

fn leading_stack_frame(line: &str) -> bool {
    let Some(frame) = line.strip_prefix("at ") else {
        return false;
    };
    frame.contains('/')
        || frame.contains('\\')
        || frame.contains("$bunfs/")
        || frame.contains("$native/")
        || frame.contains("native:")
        || frame.contains("node:")
        || frame.contains("[native code]")
}

fn repeated_error_class(detail: &str) -> Option<&str> {
    let (class, repeated) = detail.split_once(':')?;
    let class = class.trim();
    let repeated = repeated.trim();
    (class == repeated
        && class.ends_with("Error")
        && class
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_'))
    .then_some(class)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn launch_internal_doc_refusal_keeps_rule_path_and_sizes_beyond_host_detail_limit() {
        let path = format!(
            ".cortexkit/internal-docs/{}/file.log",
            "subdirectory/".repeat(32)
        );
        let detail = format!(
            "internal_doc_input_refused: size cap at {path} (1314800 bytes; cap 1048576 bytes)"
        );
        assert_eq!(
            super::render_failure_fields(&json!({"message": detail}))["message"],
            detail
        );
    }

    use super::{
        render_failure_detail, render_failure_fields, FAILURE_DETAIL_TRUNCATION_MARKER,
        MAX_RENDERED_FAILURE_DETAIL_CHARS,
    };

    const MC_BUN_STACK_SPECIMEN: &str = concat!(
        "UnknownError: UnknownError\n",
        "    at <anonymous> (/$bunfs/root/opencode:1096:2103)\n",
        "    at SessionPrompt.createUserMessage (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at processTicksAndRejections (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at dispatch (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at send (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at apply (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at next (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at route (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at execute (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at wake (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at consume (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at invoke (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at run (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)\n",
        "    at native (native:1:1)\n",
        "    at finish (/$bunfs/root/chunk-zvg1eb9h.js:1096:2103)",
    );

    #[test]
    fn mc_bun_stack_specimen_renders_one_clean_error_line() {
        let rendered = render_failure_detail(MC_BUN_STACK_SPECIMEN);
        assert_eq!(rendered, "UnknownError: no further detail from host");
        assert!(!rendered.contains('\n'));
        assert!(!rendered.contains("$bunfs"));
    }

    #[test]
    fn frame_stripper_preserves_mid_prose_mutation_proof() {
        let detail = "provider quota exhausted, resets at 03:00";
        assert_eq!(render_failure_detail(detail), detail);
    }

    #[test]
    fn truncation_discloses_omitted_failure_detail() {
        let rendered = render_failure_detail(&"x".repeat(500));
        assert_eq!(rendered.chars().count(), MAX_RENDERED_FAILURE_DETAIL_CHARS);
        assert!(rendered.ends_with(FAILURE_DETAIL_TRUNCATION_MARKER));
    }

    #[test]
    fn tautological_error_class_keeps_the_class_and_explains_missing_detail() {
        assert_eq!(
            render_failure_detail("UnknownError: UnknownError"),
            "UnknownError: no further detail from host"
        );
    }

    #[test]
    fn failure_field_projection_sanitizes_nested_wire_spellings_without_touching_prose() {
        let raw = json!({
            "task": {
                "lastError": MC_BUN_STACK_SPECIMEN,
                "description": "provider quota exhausted, resets at 03:00",
            },
            "attempt": {
                "errorJson": { "message": MC_BUN_STACK_SPECIMEN },
            },
        });
        let rendered = render_failure_fields(&raw);
        assert_eq!(
            rendered["task"]["lastError"],
            "UnknownError: no further detail from host"
        );
        assert_eq!(
            rendered["attempt"]["errorJson"]["message"],
            "UnknownError: no further detail from host"
        );
        assert_eq!(
            rendered["task"]["description"],
            "provider quota exhausted, resets at 03:00"
        );
        assert_eq!(raw["task"]["lastError"], MC_BUN_STACK_SPECIMEN);
    }
}
