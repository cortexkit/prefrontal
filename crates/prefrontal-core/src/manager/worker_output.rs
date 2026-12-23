//! Whether a worker has produced anything.

use serde_json::Value;

use super::canonical::CanonicalPart;

/// Whether this part of a message shows that the worker did something.
pub fn shows_work(part: &CanonicalPart) -> bool {
    match part {
        CanonicalPart::Text { text } | CanonicalPart::Reasoning { text } => !is_blank(text),
        CanonicalPart::ToolCall { .. } => true,
        // A failed call was still made, so `is_error` doesn't matter.
        CanonicalPart::ToolResult { content, .. } => result_has_content(content),
        // A turn can end without the worker having written or called anything.
        CanonicalPart::TurnEnd { .. } => false,
    }
}

/// Whether a tool's result carries something to read.
pub fn result_has_content(result: &Value) -> bool {
    match result {
        Value::Null => false,
        Value::String(text) => !is_blank(text),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
        // `0` and `false` are answers too.
        Value::Bool(_) | Value::Number(_) => true,
    }
}

fn is_blank(text: &str) -> bool {
    text.trim().is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::canonical::StopReason;
    use serde_json::json;

    fn tool_result(content: Value, is_error: bool) -> CanonicalPart {
        CanonicalPart::ToolResult {
            call_id: None,
            content,
            is_error,
        }
    }

    #[test]
    fn a_result_without_anything_to_read_has_no_content() {
        for empty in [json!(null), json!(""), json!(" \n\t"), json!([]), json!({})] {
            assert!(!result_has_content(&empty), "{empty}");
        }
    }

    #[test]
    fn every_other_result_has_content_even_zero_and_false() {
        for full in [
            json!("rows"),
            json!(" x "),
            json!(0),
            json!(0.0),
            json!(42),
            json!(false),
            json!(true),
            json!([0]),
            json!([{"type": "text", "text": "peer reply"}]),
            json!({"exit_code": 0}),
        ] {
            assert!(result_has_content(&full), "{full}");
        }
    }

    #[test]
    fn text_and_reasoning_show_work_unless_they_are_blank() {
        for (text, expected) in [
            ("done", true),
            (" x\n", true),
            ("", false),
            (" \n\t", false),
        ] {
            let written = CanonicalPart::Text { text: text.into() };
            let thought = CanonicalPart::Reasoning { text: text.into() };
            assert_eq!(shows_work(&written), expected, "text {text:?}");
            assert_eq!(shows_work(&thought), expected, "reasoning {text:?}");
        }
    }

    #[test]
    fn a_tool_call_shows_work_even_without_input() {
        assert!(shows_work(&CanonicalPart::ToolCall {
            name: "read".into(),
            input: json!(null),
            state: None,
            in_flight: None,
            call_id: None,
            started_at: None,
        }));
    }

    #[test]
    fn a_tool_result_shows_work_by_its_content_whether_or_not_the_tool_failed() {
        for is_error in [false, true] {
            assert!(shows_work(&tool_result(json!("boom"), is_error)));
            assert!(shows_work(&tool_result(json!(0), is_error)));
            assert!(!shows_work(&tool_result(json!(" "), is_error)));
            assert!(!shows_work(&tool_result(json!(null), is_error)));
        }
    }

    #[test]
    fn the_end_of_a_turn_shows_no_work() {
        assert!(!shows_work(&CanonicalPart::TurnEnd {
            stop_reason: StopReason::Stop,
        }));
    }
}
