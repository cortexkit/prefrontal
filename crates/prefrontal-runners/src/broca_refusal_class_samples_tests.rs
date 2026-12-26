//! Broca's exact `session.send` refusal bodies for a run it cannot resolve, as Core's
//! planned first send receives them. See `test-vectors/broca-refusal-class-v1/README.md`.
//!
//! The runner contract decides retry by the refusal's code alone, so every test that
//! reads these also feeds each body with its `detail.class` absent, flipped and unknown
//! ([`class_variants`]) and expects the same outcome.

use serde_json::{json, Value};

pub const SAMPLES: &[(&str, &[u8])] = &[
    // P: `open_failed`, classed permanent.
    (
        "core-plan-send/model_no_catalog_row.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/model_no_catalog_row.after.json"
        ),
    ),
    // The same refusal from an older Broca: a bare `open_failed` with no detail.
    (
        "core-plan-send/model_no_catalog_row.before.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/model_no_catalog_row.before.json"
        ),
    ),
    // V: `variant_unsupported` whose refused variant is listed as defined.
    (
        "core-plan-send/variant_no_route_tier.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/variant_no_route_tier.after.json"
        ),
    ),
    // V: `variant_unsupported` for a variant the model does not define.
    (
        "core-plan-send/variant_not_defined.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/variant_not_defined.after.json"
        ),
    ),
    // T: `transient`, classed transient.
    (
        "core-plan-send/catalog_not_loaded.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/catalog_not_loaded.after.json"
        ),
    ),
    // C: `transient` whose detail names the vault credential listing as its cause.
    (
        "core-plan-send/credentials_unavailable.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/credentials_unavailable.after.json"
        ),
    ),
    // Broca stopping for a restart, on a first send to a new session.
    (
        "core-plan-send/module_stopping.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/module_stopping.after.json"
        ),
    ),
    // Broca stopping for a restart, on a keyed resend of a send it already admitted.
    (
        "core-plan-send/module_stopping_resend.after.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/module_stopping_resend.after.json"
        ),
    ),
    // The same stop from an older Broca: a bare `open_failed`, which the contract makes final.
    (
        "core-plan-send/module_stopping.before.json",
        include_bytes!(
            "../../../test-vectors/broca-refusal-class-v1/core-plan-send/module_stopping.before.json"
        ),
    ),
];

/// The refusal bodies the runner contract makes final.
pub const FINAL: &[&str] = &[
    "core-plan-send/model_no_catalog_row.after.json",
    "core-plan-send/model_no_catalog_row.before.json",
    "core-plan-send/variant_no_route_tier.after.json",
    "core-plan-send/variant_not_defined.after.json",
];

/// The refusal bodies the runner contract lets core send again unchanged.
pub const RETRYABLE: &[&str] = &[
    "core-plan-send/catalog_not_loaded.after.json",
    "core-plan-send/credentials_unavailable.after.json",
    "core-plan-send/module_stopping.after.json",
    "core-plan-send/module_stopping_resend.after.json",
];

pub fn sample(name: &str) -> Value {
    let (_, bytes) = SAMPLES.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

/// `body` as Broca sent it, then with `detail.class` removed, set to the opposite of
/// the sample's own class, and set to a value no contract defines.
pub fn class_variants(body: &Value) -> Vec<Value> {
    let opposite = if body["detail"]["class"] == "transient" {
        "permanent"
    } else {
        "transient"
    };
    let with_class = |class: Option<&str>| {
        let mut body = body.clone();
        let mut detail = body["detail"].as_object().cloned().unwrap_or_default();
        match class {
            Some(class) => {
                detail.insert("class".into(), json!(class));
            }
            None => {
                detail.remove("class");
            }
        }
        body["detail"] = Value::Object(detail);
        body
    };
    vec![
        body.clone(),
        with_class(None),
        with_class(Some(opposite)),
        with_class(Some("sideways")),
    ]
}

/// Every final and retryable sample with each of its class variants, labelled.
pub fn cases(names: &[&str]) -> Vec<(String, Value)> {
    names
        .iter()
        .flat_map(|name| {
            class_variants(&sample(name))
                .into_iter()
                .enumerate()
                .map(move |(index, body)| (format!("{name}#{index}"), body))
        })
        .collect()
}

pub fn module_error(body: &Value) -> crate::llm_runner_consumer::LlmRunnerConsumerError {
    crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: body["code"].as_str().unwrap().into(),
        message: body["message"].as_str().unwrap().into(),
        detail: body.get("detail").cloned(),
    }
}

#[test]
fn refusal_class_samples_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-refusal-class-v1/SHA256SUMS");
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
    assert_eq!(
        sample("core-plan-send/credentials_unavailable.after.json"),
        json!({"code":"transient","message":"the vault credential listing has not loaded yet",
            "detail":{"cause":"credentials_unavailable","class":"transient"}})
    );
}

/// The shared decision reads the outer code only: each sample and its class variants
/// get the same answer, an older bare `open_failed` is final, a code this build does
/// not know is final even when classed transient, and the contract's
/// `session_released` may be sent again.
#[test]
fn refusal_class_samples_decide_retry_by_code_alone() {
    use crate::llm_runner_consumer::{is_permanent_send_refusal, permanent_open_refusal_code};
    for (label, body) in cases(FINAL) {
        let error = module_error(&body);
        assert!(is_permanent_send_refusal(&error), "{label}");
        assert_eq!(
            permanent_open_refusal_code(&error),
            body["code"].as_str(),
            "{label}"
        );
    }
    for (label, body) in cases(RETRYABLE) {
        let error = module_error(&body);
        assert!(!is_permanent_send_refusal(&error), "{label}");
        assert_eq!(permanent_open_refusal_code(&error), None, "{label}");
        let wire: subc_protocol::ErrorBody = serde_json::from_value(body).unwrap();
        assert!(
            crate::llm_runner_consumer::refused_send::retryable_send_refusal(&wire),
            "{label}"
        );
    }
    for code in ["model_unknown", "provider_not_signed_in"] {
        let error =
            module_error(&json!({"code":code,"message":"refused","detail":{"class":"permanent"}}));
        assert!(is_permanent_send_refusal(&error), "{code}");
        assert_eq!(permanent_open_refusal_code(&error), Some(code));
    }
    let unknown = json!({"code":"future_refusal","message":"later","detail":{"class":"transient"}});
    assert!(is_permanent_send_refusal(&module_error(&unknown)));
    // An older Broca's stop refusal is a bare `open_failed`: final, whatever its message.
    assert!(is_permanent_send_refusal(&module_error(&sample(
        "core-plan-send/module_stopping.before.json"
    ))));
    // Broca's final account refusal is neither retryable nor an account wait, even when
    // classed transient.
    let account_final = json!({"code":"account_selection_final","message":"refused",
        "detail":{"routing_code":"account_not_authorized","class":"transient"}});
    assert!(is_permanent_send_refusal(&module_error(&account_final)));
    let released =
        json!({"code":"session_released","message":"released","detail":{"class":"permanent"}});
    assert!(!is_permanent_send_refusal(&module_error(&released)));
}
