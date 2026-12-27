//! How a runner's refusal or failed run is recorded.

use serde_json::Value;

use super::{refusal_rule, CanonicalEvent, STEER_AUTH_REFUSED};

pub(super) fn provider_error_event(session_id: &str, error: &Value) -> CanonicalEvent {
    if refusal_rule::spending_placement_run_error(error) {
        return CanonicalEvent::SessionError {
            session_id: session_id.to_string(),
            name: refusal_rule::SPENDING_PLACEMENT_CHANGED.to_string(),
            message: String::new(),
        };
    }
    let name = error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| error.get("class").and_then(Value::as_str))
        .unwrap_or("LlmRunnerProviderError")
        .to_string();
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            if error.is_null() {
                "Broca reported an error".to_string()
            } else {
                error.to_string()
            }
        });
    CanonicalEvent::SessionError {
        session_id: session_id.to_string(),
        name,
        message,
    }
}

/// The reason recorded for a `session.send` Broca refused under its own code.
pub fn send_refusal_reason(body: &subc_protocol::ErrorBody) -> String {
    if refusal_rule::spending_placement_send_refusal(&body.code, body.detail.as_ref()) {
        return refusal_rule::SPENDING_PLACEMENT_CHANGED.to_owned();
    }
    let auth_field = body
        .detail
        .as_ref()
        .and_then(|detail| detail.get("field"))
        .and_then(Value::as_str)
        == Some("auth");
    if body.code == "invalid_params" && auth_field {
        return format!("{STEER_AUTH_REFUSED}: {}", body.message);
    }
    format!("{}: {}", body.code, body.message)
}
