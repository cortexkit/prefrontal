use super::*;

fn sent() -> Value {
    json!({"model":{"provider":"openai","model":"gpt-6-luna","variant":"medium"}})
}

#[test]
fn typed_variant_refusal_uses_only_an_offered_lower_level() {
    use sha2::{Digest, Sha256};
    // Pin the producer's exact unsupported-variant wire bytes, then decode fields by key.
    // Source: Broca f77ed1fc, serve.rs: variant_unsupported_error_body_pins_wire_bytes.
    let bytes = include_bytes!(
        "../../../prefrontal-core-module/tests/fixtures/broca-variant-unsupported.json"
    );
    assert_eq!(bytes.len(), 286);
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "89485bae4c3876d2ff550f9adcf72898b58da76954bba388d56da3052d191643"
    );
    let body: Value = serde_json::from_slice(bytes).unwrap();
    let mut error = LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: body["code"].as_str().unwrap().into(),
        message: body["message"].as_str().unwrap().into(),
        detail: Some(body["detail"].clone()),
    };
    let params = json!({"model":{"provider":"anthropic","model":"claude-opus-5","variant":"max"}});
    assert_eq!(
        short_variant_fallback(&error, &params),
        Some(Some("high".into()))
    );
    let mut params = params;
    params["model"]["variant"] = json!("medium");
    if let LlmRunnerConsumerError::Module { detail, .. } = &mut error {
        detail.as_mut().unwrap()["variant"] = json!("medium");
    }
    // `medium` is listed as defined but was refused: never offer it again.
    assert_eq!(
        short_variant_fallback(&error, &params),
        Some(Some("low".into()))
    );
    for defined in [json!([]), json!(["high"]), json!(["priority"])] {
        if let LlmRunnerConsumerError::Module { detail, .. } = &mut error {
            detail.as_mut().unwrap()["defined"] = defined;
        }
        assert_eq!(short_variant_fallback(&error, &params), Some(None));
    }
    let mut wrong_model = params.clone();
    wrong_model["model"]["model"] = json!("other");
    assert_eq!(short_variant_fallback(&error, &wrong_model), None);
}

#[tokio::test]
async fn short_variant_retry_is_once_and_never_on_ambiguous_failure() {
    for code in ["variant_unsupported", "transient", "open_failed"] {
        let mut sends = Vec::new();
        let outcome = send_short_with(
            sent(),
            crate::short_model_calls::ATHENA_CLASSIFY,
            |params| {
                sends.push(params);
                std::future::ready(Err(LlmRunnerConsumerError::Module {
                    method: "session.send".into(),
                    code: code.into(),
                    message: "provider connection lost".into(),
                    detail: Some(
                        json!({"model":"openai/gpt-6-luna","variant":"medium","defined":["low"]}),
                    ),
                }))
            },
        )
        .await;
        assert!(outcome.is_err());
        assert_eq!(
            sends.len(),
            if code == "variant_unsupported" { 2 } else { 1 }
        );
        if sends.len() == 2 {
            assert_eq!(sends[1]["model"]["variant"], "low");
        }
    }
}

#[tokio::test]
async fn short_variant_retry_never_resends_the_refused_variant() {
    use crate::broca_refusal_class_samples::{cases, module_error};
    for (label, body) in cases(&[
        "core-plan-send/variant_no_route_tier.after.json",
        "core-plan-send/variant_not_defined.after.json",
    ]) {
        let (provider, model) = body["detail"]["model"]
            .as_str()
            .unwrap()
            .split_once('/')
            .unwrap();
        let refused = body["detail"]["variant"].as_str().unwrap();
        let params = json!({"model":{"provider":provider,"model":model,"variant":refused}});
        let mut sends = Vec::new();
        let outcome = send_short_with(
            params,
            crate::short_model_calls::ATHENA_CLASSIFY,
            |params| {
                sends.push(params);
                std::future::ready(Err(module_error(&body)))
            },
        )
        .await;
        assert!(outcome.is_err(), "{label}");
        assert_eq!(sends.len(), 2, "{label}: one adapted request, never a loop");
        assert_ne!(
            sends[0], sends[1],
            "{label}: the refused bytes are never sent again"
        );
        assert_ne!(sends[1]["model"]["variant"], refused, "{label}");
        // `minimal` is listed as defined but has no route tier; nothing below it is
        // defined, so the adapted request omits the variant. `max` falls to `high`.
        let expected = if refused == "minimal" {
            Value::Null
        } else {
            json!("high")
        };
        assert_eq!(sends[1]["model"]["variant"], expected, "{label}");
    }
}

#[tokio::test]
async fn open_failed_variant_message_never_resends() {
    let mut sends = 0;
    let result = send_short_with(
        json!({"model":{"provider":"anthropic","model":"claude-opus-5","variant":"bogus"}}),
        crate::short_model_calls::ATHENA_CLASSIFY,
        |_| {
            sends += 1;
            std::future::ready(Err(LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: "open_failed".into(),
                message: "open failed: run resolution failed: model 'anthropic/claude-opus-5' does not define variant 'bogus'; its variants are [low, medium, high, xhigh, max]".into(),
                detail: None,
            }))
        },
    ).await;
    assert!(result.is_err());
    assert_eq!(sends, 1);
}

// Reader check for Thalamus failed tool calls, declared here to keep the
// consumer module under its size ceiling.
#[path = "thalamus_tool_result_errors_tests.rs"]
mod thalamus_tool_result_errors;
