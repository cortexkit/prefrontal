//! Reads a worker's captured delivery facts out of its stored result text.

use super::delivery_result_value;

pub(super) fn captured_delivery_repo_path(result_text: &str) -> Option<String> {
    delivery_result_value(result_text)?
        .pointer("/artifacts/repo_path")?
        .as_str()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_string)
}

pub(super) fn captured_delivery_was_observed(result_text: &str) -> bool {
    delivery_result_value(result_text)
        .and_then(|value| {
            value
                .get("delivery_observed")
                .and_then(serde_json::Value::as_bool)
        })
        .unwrap_or(false)
}
