use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::Value;

/// Events that say what a run does and bring no text for the live display.
pub(super) fn known_without_text(event: &Value) -> bool {
    matches!(
        event["type"].as_str(),
        Some(
            "message_started"
                | "message_finished"
                | "tool_started"
                | "tool_finished"
                | "tool_changed"
                | "run_started"
                | "run_finished"
                | "run_paused"
                | "run_status"
                | "reply_method_changed"
                | "turn_end_word_changed"
                | "model_changed"
                | "model_change_failed"
                | "tool_input_delta"
        )
    )
}

/// Log a live display event that wasn't understood, once per session and kind.
pub(super) fn note(session_id: &str, event: &Value) {
    let kind = event
        .get("type")
        .or_else(|| event.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    if !nothing_to_show(kind, event) && first_skipped_display_event(session_id, kind) {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: skipping unrecognized live display event {kind:?} in session {session_id:?}");
    }
}

/// Events that are understood but have no text for the live display. Some models
/// hide their reasoning and stream it as pieces with empty text.
fn nothing_to_show(kind: &str, event: &Value) -> bool {
    kind == "notice_delivered"
        || matches!(kind, "text_delta" | "reasoning_delta") && event["delta"] == ""
}

pub(super) fn first_skipped_display_event(session_id: &str, kind: &str) -> bool {
    static SEEN: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();
    prefrontal_core::held_memory::once("runner.skipped_display_log", &SEEN)
        .lock()
        .expect("display log poisoned")
        .insert((session_id.to_string(), kind.to_string()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_provider_retry_and_its_end_have_no_text_to_show() {
        assert!(known_without_text(
            &json!({"type":"run_status", "awaits":{"party":"runner", "reason":"provider_retry"}})
        ));
        assert!(known_without_text(&json!({"type":"run_status"})));
    }

    #[test]
    fn a_model_change_inside_a_turn_has_no_text_to_show() {
        use cortexkit_role_llm_runner::live::event_types::{MODEL_CHANGED, MODEL_CHANGE_FAILED};
        for kind in [MODEL_CHANGED, MODEL_CHANGE_FAILED] {
            assert!(known_without_text(&json!({"type": kind})), "{kind}");
        }
    }

    #[test]
    fn only_an_event_that_was_not_understood_is_worth_a_line() {
        let silent = |event: Value| nothing_to_show(event["type"].as_str().unwrap(), &event);
        assert!(silent(
            json!({"type":"notice_delivered","mid":"m","text":"a note"})
        ));
        assert!(silent(
            json!({"type":"reasoning_delta","message_id":"m","delta":""})
        ));
        assert!(!silent(
            json!({"type":"reasoning_delta","delta":"a thought without its message"})
        ));
        assert!(!silent(json!({"type":"reasoning_delta","message_id":"m"})));
        assert!(!silent(json!({"type":"something_new"})));
        assert!(first_skipped_display_event(
            "skipped-session",
            "something_new"
        ));
        assert!(!first_skipped_display_event(
            "skipped-session",
            "something_new"
        ));
    }
}
