//! Retry only named mid-stream failures, not every provider error ending a Broca run.

use serde_json::Value;

pub const OPENAI_RESPONSES_STREAM_ERROR: &str = "OpenAI Responses stream reported an error";

/// Broca sends this code only for the ChatGPT/Codex response limit. Do not match prose.
pub fn is_response_deadline(error: &Value) -> bool {
    error.get("provider_code").and_then(Value::as_str) == Some("response_deadline")
}

/// `unfinished_step` comes from the last assistant message in Broca's transcript. HTTP
/// 200 alone is not a cut: the provider must have errored before finishing that step.
pub fn broca_stream_cut(error: &Value, unfinished_step: bool) -> bool {
    if is_response_deadline(error) {
        return true;
    }
    let text = |key: &str| error.get(key).and_then(Value::as_str).unwrap_or_default();
    let class = text("class");
    let code = error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let message = error.as_str().unwrap_or_else(|| text("message"));
    let lower = message.to_ascii_lowercase();
    let status = error.get("status").and_then(Value::as_u64);

    // Unknown provider codes are not transport evidence. This also keeps newly named
    // auth, quota and request refusals out even when their messages quote the cut text.
    if !matches!(
        code.to_ascii_lowercase().as_str(),
        "" | "provider_error"
            | "stream_error"
            | "connection_reset"
            | "econnreset"
            | "unexpected_eof"
    ) {
        return false;
    }

    // Typed refusals win even if the provider's message quotes a stream failure.
    if !matches!(class, "" | "transient" | "provider_error" | "transport")
        || matches!(status, Some(400..=499))
        || super::broca_quota_exhaustion(error, 0).is_some()
        || [
            "quota",
            "account limit",
            "usage limit",
            "unauthorized",
            "forbidden",
            "authentication",
            "invalid api key",
            "context length",
            "context_length",
            "context overflow",
            "invalid request",
            "refusal",
            "content_filter",
        ]
        .iter()
        .any(|phrase| lower.contains(phrase))
    {
        return false;
    }

    // Reqwest reports a dropped response body using this sentence. It names a stream
    // chunk, not a schema/config decode, and shares the existing stream-cut budget.
    message == "stream chunk: error decoding response body"
        || message == OPENAI_RESPONSES_STREAM_ERROR
        || (status == Some(200)
            && (code == "provider_error" || class == "provider_error")
            && unfinished_step)
        || ((unfinished_step || lower.contains("stream") || lower.contains("response.completed"))
            && [
                "connection reset",
                "econnreset",
                "unexpected eof",
                "eof mid-stream",
                "eof before response.completed",
            ]
            .iter()
            .any(|phrase| lower.contains(phrase)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn broca_response_deadline_fixture_is_classified_by_code_only() {
        let mut error: Value = serde_json::from_str(include_str!(
            "../../../prefrontal-core-module/tests/fixtures/broca_response_deadline_error.json"
        ))
        .unwrap();
        assert!(is_response_deadline(&error));
        assert!(broca_stream_cut(&error, false));
        error["message"] = json!("the vendor may change this prose");
        assert!(is_response_deadline(&error));
        assert!(broca_stream_cut(&error, false));
        error.as_object_mut().unwrap().remove("provider_code");
        assert!(!is_response_deadline(&error));
        assert!(!broca_stream_cut(&error, false));
    }

    #[test]
    fn broca_stream_cut_accepts_only_named_midstream_shapes() {
        assert!(broca_stream_cut(
            &json!({"class":"transient", "status":200,
            "provider_code":"provider_error", "message":OPENAI_RESPONSES_STREAM_ERROR}),
            false
        ));
        let provider_error = json!({"class":"transient", "status":200,
            "provider_code":"provider_error", "message":"provider disconnected"});
        assert!(broca_stream_cut(&provider_error, true));
        assert!(!broca_stream_cut(&provider_error, false));
        for message in [
            "connection reset by peer mid-stream",
            "unexpected EOF before response.completed",
        ] {
            assert!(broca_stream_cut(
                &json!({"class":"transient", "message":message}),
                false
            ));
        }
        for message in [
            "engine crashed",
            "connection refused",
            "unexpected EOF reading config",
        ] {
            assert!(!broca_stream_cut(
                &json!({"class":"transient", "message":message}),
                false
            ));
        }
    }

    #[test]
    fn broca_response_body_decode_error_is_an_allowlisted_stream_cut() {
        let message = "stream chunk: error decoding response body";
        assert!(broca_stream_cut(
            &json!({"class":"transient", "message":message}),
            false
        ));
        assert!(broca_stream_cut(&json!(message), false));
        for error in [
            json!({"class":"permanent", "message":message}),
            json!({"class":"transient", "status":401, "message":message}),
            json!({"class":"transient", "provider_code":"invalid_request_error", "message":message}),
            json!({"class":"transient", "message":"error decoding response body"}),
            json!({"class":"transient", "message":"schema: stream chunk: error decoding response body"}),
        ] {
            assert!(!broca_stream_cut(&error, false), "{error}");
        }
    }

    #[test]
    fn broca_stream_cut_never_resumes_quota_errors() {
        for code in [
            "account_limit_exhausted",
            "quota_exhausted",
            "insufficient_quota",
            "billing_exhausted",
            "provider_quota_error",
        ] {
            assert!(
                !broca_stream_cut(
                    &json!({"class":"transient", "status":200,
                "provider_code":code, "message":OPENAI_RESPONSES_STREAM_ERROR}),
                    true
                ),
                "{code}"
            );
        }
    }

    #[test]
    fn broca_stream_cut_never_resumes_deterministic_errors() {
        for (class, code, status) in [
            ("context_overflow", "provider_error", 200),
            ("transient", "context_length_exceeded", 200),
            ("auth_required", "provider_error", 200),
            ("transient", "invalid_api_key", 200),
            ("transient", "authentication_failed", 200),
            ("permanent", "provider_error", 200),
            ("transient", "invalid_request_error", 200),
            ("transient", "content_filter", 200),
            ("transient", "provider_error", 401),
        ] {
            assert!(
                !broca_stream_cut(
                    &json!({"class":class, "provider_code":code,
                "status":status, "message":OPENAI_RESPONSES_STREAM_ERROR}),
                    true
                ),
                "{class}/{code}/{status}"
            );
        }
    }
}
