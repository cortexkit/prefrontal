use super::LlmRunnerLineageRunState;
use crate::text_bounds::truncate_utf8_bytes;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::wakes::render::sanitize_wake_value;
use serde::Deserialize;
use serde_json::Value;

pub const FROZEN_RENDER_CONFIG_DRIFT: &str = "frozen_render_config_drift";

/// Broca can end an old run before asking the provider when the frozen render
/// config is incompatible with the current runner. Use the wire code, not prose.
pub fn is_runner_resume_refusal(error: &Value) -> bool {
    [error, error.get("provider").unwrap_or(&Value::Null)]
        .into_iter()
        .any(|error| {
            ["code", "provider_code", "providerCode"].iter().any(|key| {
                error.get(*key).and_then(Value::as_str) == Some(FROZEN_RENDER_CONFIG_DRIFT)
            })
        })
}

/// The runner itself ended the run: its process ended unsealed, it refused to
/// resume the run, or the session's scope stayed ended. No provider answered, so
/// the run counts as interrupted.
pub fn is_runner_ending(error: &Value) -> bool {
    is_previous_process_ended_unsealed(error)
        || is_runner_resume_refusal(error)
        || is_scope_end(error)
}

/// Names the end of a run whose tools could no longer be called, because the
/// session's scope had ended and didn't come back.
pub const SCOPE_ENDED: &str = "scope_ended";

pub fn is_scope_end(error: &Value) -> bool {
    error.get("provider_code").and_then(Value::as_str) == Some(SCOPE_ENDED)
}

/// Model Runner before 0.4.287 reported such an end as an interruption with this
/// reason, and stored chats still do. Newer releases report an error, which reads
/// like a provider's. Give both the older form, so nobody blames the model.
pub(super) fn scope_end_as_interruption(
    state: &mut Option<LlmRunnerLineageRunState>,
    reason: &mut Option<String>,
    error: &mut Option<Value>,
) {
    if *state == Some(LlmRunnerLineageRunState::Error) && error.as_ref().is_some_and(is_scope_end) {
        *state = Some(LlmRunnerLineageRunState::Interrupted);
        *reason = Some(SCOPE_ENDED.into());
        *error = None;
    }
}

/// Model Runner ended the old run because its process ended before the run was
/// sealed; the run itself did not fail.
pub fn is_previous_process_ended_unsealed(error: &Value) -> bool {
    error.get("provider_code").and_then(Value::as_str) == Some("previous_process_ended_unsealed")
}

/// The run stopped because the session's account changed under it.
pub fn is_account_changed(snapshot: &super::LlmRunnerStatusSnapshot) -> bool {
    snapshot
        .error
        .as_ref()
        .is_some_and(|error| error["provider_code"].as_str() == Some("account_changed"))
}

/// Extract a provider's useful message from its response body, falling back to
/// the raw message when the body is not JSON or has no message field.
pub fn provider_message_from_error(error: &Value) -> Option<String> {
    if is_runner_resume_refusal(error) {
        return None;
    }
    let provider = error.get("provider").unwrap_or(error);
    let raw = provider
        .get("message")
        .or_else(|| provider.get("detail"))
        .or_else(|| error.get("message"))
        .or_else(|| error.get("detail"))
        .and_then(Value::as_str)?;
    let inner = raw
        .find('{')
        .and_then(|start| {
            let mut deserializer = serde_json::Deserializer::from_str(&raw[start..]);
            Value::deserialize(&mut deserializer).ok()
        })
        .and_then(|body| {
            body.get("error")
                .and_then(|error| error.get("message"))
                .or_else(|| body.get("message"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    Some(sanitize_provider_message(inner.as_deref().unwrap_or(raw)))
}

/// Keep provider-supplied text safe and bounded before it enters a wake or ask.
pub fn sanitize_provider_message(message: &str) -> String {
    let sanitized = sanitize_wake_value(message).replace('>', "\u{203a}");
    let sanitized = sanitized.trim();
    let mut chars = sanitized.chars();
    let prefix = chars.by_ref().take(300).collect::<String>();
    if chars.next().is_some() {
        let prefix = prefix.chars().take(297).collect::<String>();
        format!("{prefix}...")
    } else {
        prefix
    }
}

pub fn provider_message_from_error_json(error_json: Option<&str>) -> Option<String> {
    let error = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok())?;
    if is_runner_resume_refusal(&error) {
        return None;
    }
    if let Some(provider) = error.get("provider") {
        return provider_message_from_error(provider);
    }
    let has_provider_marker = error.get("status").is_some() || error.get("provider_code").is_some();
    has_provider_marker
        .then(|| provider_message_from_error(&error))
        .flatten()
}

fn error_is_provider_refusal(error_json: Option<&str>) -> bool {
    let Some(error) = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return false;
    };
    !is_runner_resume_refusal(&error)
        && (error.get("code").and_then(Value::as_str)
            == Some(crate::llm_runner_consumer::PROVIDER_REFUSED)
            || error
                .get("provider")
                .and_then(|provider| provider.get("class"))
                .and_then(Value::as_str)
                == Some("permanent"))
}

/// The latest provider refusal is useful even when a parked pre-mint campaign
/// has no slices or a live owner ask is not present in the view.
pub fn last_provider_refusal_reason(attempts: &[LlmAttemptRecord]) -> Option<String> {
    attempts
        .iter()
        .rev()
        .find(|attempt| error_is_provider_refusal(attempt.error_json.as_deref()))
        .map(spec_merge_last_attempt_error)
}

/// Render the last recorded error (code + detail) from a failed spec merge
/// aggregator attempt, including the provider's own message when available.
pub fn spec_merge_last_attempt_error(attempt: &LlmAttemptRecord) -> String {
    spec_merge_attempt_error(attempt.error_json.as_deref())
}

pub fn spec_merge_attempt_error(error_json: Option<&str>) -> String {
    let parsed = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let code = parsed
        .as_ref()
        .and_then(|value| value.get("code"))
        .and_then(Value::as_str)
        .unwrap_or("unknown_attempt_error");
    let detail = parsed
        .as_ref()
        .and_then(|value| value.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let provider_message = provider_message_from_error_json(error_json);
    let mut parts = Vec::new();
    if !detail.is_empty() {
        parts.push(truncate_utf8_bytes(detail, 240).to_string());
    }
    if let Some(message) = provider_message {
        parts.push(format!("provider: {message}"));
    }
    if parts.is_empty() {
        code.to_string()
    } else {
        format!("{code}: {}", parts.join("; "))
    }
}
