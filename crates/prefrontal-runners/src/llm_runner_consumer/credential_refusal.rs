//! Recognize a Broca run the provider refused because of the run's credential itself,
//! and turn it into the evidence routing fences that (provider, credential) pair with.
//!
//! Broca records the error that ended a run in `run.status.error`. Two refusals are
//! about the credential, not the model, and waiting fixes neither:
//!
//! - entitlement: HTTP 403 `ENTITLEMENT_ERROR` ("the user is not subscribed to
//!   required model plan"), class `permanent`.
//! - empty balance: `billing_exhausted` (xAI's spending limit, Anthropic's "credit
//!   balance too low", OpenAI's `insufficient_quota`, OpenCode's HTTP 402
//!   "Insufficient account funds"), class `permanent`.
//! - too little balance: `credit_insufficient` (OpenRouter's HTTP 402 "This request
//!   requires more credits"), class `permanent`. Broca reports how many tokens the
//!   balance still affords (`affordable_max_tokens`), so a much smaller request could
//!   still pass; routing fences it like an empty balance because the account is
//!   what needs topping up, not the model or the request shape.
//!
//! The credential is only ever one Broca names for the run: `run.status`
//! `auth_selection` first (the credential Broca froze at admission, from Broca
//! 0.3.251), then the error's own `credential_id`. Without either, nothing is
//! fenced: guessing the credential from core's admission decision could fence a
//! credential the run never used.
//!
//! Every model of the provider fails the same way through that credential, so
//! routing must stop choosing the provider through it; other credentials for the
//! provider (for example the other keys of an API-key pool) are unaffected.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::routing_wire::{CredentialRefusal, ProviderOutcome};
use serde_json::Value;

/// The provider code of a permanent refusal of the account's entitlement.
pub const ENTITLEMENT_ERROR: &str = "ENTITLEMENT_ERROR";

/// The provider code of an organization whose policy forbids the account's kind of sign-in.
pub const OAUTH_NOT_ALLOWED: &str = "oauth_not_allowed_for_organization";

/// Set once an entitlement refusal arrived naming no credential, so that is logged once.
static MISSING_AUTH_SELECTION_LOGGED: AtomicBool = AtomicBool::new(false);

/// Which permanent refusal of a credential a Broca run error is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRefusalKind {
    /// `ENTITLEMENT_ERROR`: the account has no plan for the provider's models.
    Entitlement,
    /// `billing_exhausted` (or the legacy `insufficient_quota`): no paid balance.
    BillingExhausted,
    /// `credit_insufficient`: the balance does not cover the request.
    CreditInsufficient,
}

/// Broca's provider code for a balance too small for the request (OpenRouter's 402).
pub const CREDIT_INSUFFICIENT: &str = "credit_insufficient";

/// The refusal `error` is, if it is one. Only class `permanent` with one of the
/// typed provider codes counts; other 403s (safety refusals, request errors,
/// transient limits) are not a refusal of the credential.
pub fn credential_refusal_kind(error: &Value) -> Option<CredentialRefusalKind> {
    if error.get("class").and_then(Value::as_str) != Some("permanent") {
        return None;
    }
    match error.get("provider_code").and_then(Value::as_str)? {
        // Meta refuses a subscription key outside its own client with
        // client_attestation_denied: the credential can't serve this runner at
        // all. Classed as an entitlement refusal, it is reported to routing,
        // which then stops choosing that credential.
        // Anthropic refuses a subscription's sign-in with OAUTH_NOT_ALLOWED when the
        // organization's policy forbids it; no new token changes that.
        ENTITLEMENT_ERROR | "client_attestation_denied" | OAUTH_NOT_ALLOWED => {
            Some(CredentialRefusalKind::Entitlement)
        }
        CREDIT_INSUFFICIENT => Some(CredentialRefusalKind::CreditInsufficient),
        code if super::is_billing_wall_code(code) => Some(CredentialRefusalKind::BillingExhausted),
        _ => None,
    }
}

/// The provider evidence that reports `error` as a refusal of the run's
/// credential, for `RouteCooldownRecorder::set_decision_outcome_with_provider`.
///
/// `None` when the error is not such a refusal, when `provider_id` is empty, or
/// when Broca named no credential (logged once for an entitlement refusal; an
/// unnamed billing wall is handled as a provider-wide wall elsewhere).
pub fn credential_refusal_outcome(
    error: &Value,
    auth_selection: Option<&str>,
    provider_id: &str,
) -> Option<ProviderOutcome> {
    let kind = credential_refusal_kind(error)?;
    if provider_id.trim().is_empty() {
        return None;
    }
    let named = |value: Option<&str>| {
        value
            .map(str::trim)
            .filter(|credential| !credential.is_empty())
            .map(str::to_string)
    };
    // Broca's naming of the run's credential: the frozen auth_selection, else the error's.
    let credential =
        named(auth_selection).or_else(|| named(error.get("credential_id").and_then(Value::as_str)));
    let Some(credential) = credential else {
        if kind == CredentialRefusalKind::Entitlement
            && !MISSING_AUTH_SELECTION_LOGGED.swap(true, Ordering::Relaxed)
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: provider {provider_id} refused a Broca run with {}, but neither run.status auth_selection nor the error's credential_id names the credential; routing is not told which credential to fence (logged once)",
                error["provider_code"].as_str().unwrap_or_default(),
            );
        }
        return None;
    };
    let code = error
        .get("provider_code")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    Some(ProviderOutcome {
        account_ref: named(error.get("account_ref").and_then(Value::as_str))
            .unwrap_or_else(|| credential.clone()),
        credential_id: Some(credential.clone()),
        resets_at_ms: None,
        credential_refusal: Some(CredentialRefusal {
            provider_id: provider_id.to_string(),
            credential_id: credential,
            code,
        }),
        ..Default::default()
    })
}

/// A synthetic Broca `run.status` entitlement 403 without a credential.
#[cfg(any(test, feature = "test-support"))]
pub const ENTITLEMENT_ERROR_RUN_STATUS: &[u8] =
    include_bytes!("../../../prefrontal-core-module/tests/fixtures/broca/run_status.entitlement_error_cline_pass.json");
#[cfg(any(test, feature = "test-support"))]
const ENTITLEMENT_ERROR_RUN_STATUS_SHA256: &str =
    "4d2ae3a2d2d920814853af6fe068634b149c288eda3f342bbf96c5b9827892b8";

/// Broca's serve-path golden of the same refusal with the run's frozen
/// `auth_selection` (`apikey:cline-pass`), at Broca commit e26e6d3f.
#[cfg(any(test, feature = "test-support"))]
pub const ENTITLEMENT_ERROR_WITH_AUTH_SELECTION_RUN_STATUS: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/run_status.frozen_auth_selection.json"
);
#[cfg(any(test, feature = "test-support"))]
const ENTITLEMENT_ERROR_WITH_AUTH_SELECTION_RUN_STATUS_SHA256: &str =
    "10bcb7ea56d199b5e45a53928330440a5121725e275c7022f6c547028c9a1f6c";

/// Broca's published golden of its serve-path OpenRouter 402 (`credit_insufficient`,
/// class permanent): a bare `run.status` result naming `apikey:openrouter` in
/// `auth_selection` and `credential_id`. Broca's credit amount is synthetic.
#[cfg(any(test, feature = "test-support"))]
const CREDIT_INSUFFICIENT_OPENROUTER_RUN_STATUS: &[u8] =
    include_bytes!("../../../prefrontal-core-module/tests/fixtures/broca/run_status.credit_insufficient_openrouter.json");
#[cfg(any(test, feature = "test-support"))]
const CREDIT_INSUFFICIENT_OPENROUTER_RUN_STATUS_SHA256: &str =
    "3325d0cda9acab9acf2e97cfee451ee2dbaf081527f69ee8bad0463508693be9";

/// The pinned OpenRouter `credit_insufficient` status result, after checking its bytes.
#[cfg(any(test, feature = "test-support"))]
pub fn credit_insufficient_fixture_result() -> Value {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!(
            "{:x}",
            Sha256::digest(CREDIT_INSUFFICIENT_OPENROUTER_RUN_STATUS)
        ),
        CREDIT_INSUFFICIENT_OPENROUTER_RUN_STATUS_SHA256,
        "the pinned credit_insufficient golden changed"
    );
    serde_json::from_slice(CREDIT_INSUFFICIENT_OPENROUTER_RUN_STATUS).expect("golden parses")
}

/// BROCA's captured run-end error of an anthropic-platform panel seat whose API key
/// had no credit, verbatim (see tests/fixtures/broca/README.md). It names the key in
/// `credential_id`.
#[cfg(any(test, feature = "test-support"))]
const LOW_CREDIT_RUN_ERROR: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/run_error.billing_exhausted_anthropic_platform_low_credit.json"
);
#[cfg(any(test, feature = "test-support"))]
const LOW_CREDIT_RUN_ERROR_SHA256: &str =
    "73b6d2064253a4a986b148b31cac976e89964fad921013bad5342ae76dd71e0b";

/// The pinned low-credit run-end error, after checking its bytes.
#[cfg(any(test, feature = "test-support"))]
pub fn low_credit_fixture_error() -> Value {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(LOW_CREDIT_RUN_ERROR)),
        LOW_CREDIT_RUN_ERROR_SHA256,
        "the pinned low-credit fixture changed"
    );
    serde_json::from_slice(LOW_CREDIT_RUN_ERROR).expect("fixture parses")
}
/// The `result` of a pinned entitlement-refusal fixture, after checking its bytes.
#[cfg(any(test, feature = "test-support"))]
pub fn entitlement_fixture_result(with_auth_selection: bool) -> Value {
    use sha2::{Digest, Sha256};
    let (bytes, sha256) = if with_auth_selection {
        (
            ENTITLEMENT_ERROR_WITH_AUTH_SELECTION_RUN_STATUS,
            ENTITLEMENT_ERROR_WITH_AUTH_SELECTION_RUN_STATUS_SHA256,
        )
    } else {
        (
            ENTITLEMENT_ERROR_RUN_STATUS,
            ENTITLEMENT_ERROR_RUN_STATUS_SHA256,
        )
    };
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        sha256,
        "the pinned entitlement fixture changed"
    );
    let envelope: Value = serde_json::from_slice(bytes).expect("fixture parses");
    envelope["result"].clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn client_attestation_denied_reports_the_frozen_credential_as_an_entitlement_refusal() {
        let mut error = json!({"class":"permanent", "provider_code":"client_attestation_denied"});
        let outcome = credential_refusal_outcome(&error, Some("oauth:test"), "synthetic").unwrap();
        let refusal = outcome.credential_refusal.unwrap();
        assert_eq!(refusal.provider_id, "synthetic");
        assert_eq!(refusal.credential_id, "oauth:test");
        assert_eq!(refusal.code, "client_attestation_denied");
        assert!(credential_refusal_outcome(&error, None, "synthetic").is_none());
        error["class"] = json!("transient");
        assert!(credential_refusal_outcome(&error, Some("oauth:test"), "synthetic").is_none());
    }

    #[test]
    fn the_captured_refusal_decodes_and_names_no_credential() {
        let status =
            super::super::decode_run_status_reply_for_test(entitlement_fixture_result(false));
        let error = status.error.expect("error");
        assert_eq!(
            credential_refusal_kind(&error),
            Some(CredentialRefusalKind::Entitlement),
            "{error}"
        );
        assert_eq!(error["status"], 403);
        assert_eq!(status.auth_selection, None);
        // No auth_selection: nothing is reported, whatever core admitted the run on.
        assert_eq!(credential_refusal_outcome(&error, None, "cline-pass"), None);
    }

    #[test]
    fn the_refusal_with_auth_selection_names_provider_credential_and_code() {
        // Broca's golden of the refusal with the run's frozen auth_selection.
        let status =
            super::super::decode_run_status_reply_for_test(entitlement_fixture_result(true));
        assert_eq!(status.auth_selection.as_deref(), Some("apikey:cline-pass"));
        let outcome = credential_refusal_outcome(
            status.error.as_ref().unwrap(),
            status.auth_selection.as_deref(),
            "cline-pass",
        )
        .expect("a credential refusal");
        // The exact wire shape routing receives as `providerOutcome`.
        assert_eq!(
            serde_json::to_value(&outcome).unwrap(),
            json!({
                "accountRef": "apikey:cline-pass",
                "credentialId": "apikey:cline-pass",
                "resetsAtMs": null,
                "credentialRefusal": {
                    "providerId": "cline-pass",
                    "credentialId": "apikey:cline-pass",
                    "code": "ENTITLEMENT_ERROR"
                }
            })
        );
    }

    #[test]
    fn only_a_permanent_entitlement_or_billing_error_is_a_credential_refusal() {
        let refusal = |class: &str, code: &str| {
            credential_refusal_outcome(
                &json!({"class": class, "status": 403, "provider_code": code}),
                Some("apikey:cline-pass"),
                "cline-pass",
            )
        };
        assert!(refusal("permanent", ENTITLEMENT_ERROR).is_some());
        assert!(refusal("permanent", "billing_exhausted").is_some());
        assert!(refusal("permanent", CREDIT_INSUFFICIENT).is_some());
        assert!(refusal("transient", CREDIT_INSUFFICIENT).is_none());
        assert!(refusal("transient", ENTITLEMENT_ERROR).is_none());
        assert!(refusal("transient", "billing_exhausted").is_none());
        assert!(refusal("permanent", "AccessDenied.Unpurchased").is_none());
        assert!(refusal("permanent", "content_filter").is_none());
        assert!(refusal("transient", "account_limit_exhausted").is_none());
        // A bare 403 with no code is not this refusal either.
        assert!(credential_refusal_outcome(
            &json!({"class": "permanent", "status": 403}),
            Some("apikey:cline-pass"),
            "cline-pass",
        )
        .is_none());
    }

    /// Broca's captured xAI spending-limit wall names its credential in the error,
    /// so it is reported without `auth_selection`; the captured wall that names no
    /// credential is not (it walls the whole provider elsewhere).
    #[test]
    fn a_named_billing_wall_reports_its_credential_and_an_unnamed_one_does_not() {
        let named = super::super::billing_exhausted_xai_account_error();
        assert_eq!(
            credential_refusal_kind(&named),
            Some(CredentialRefusalKind::BillingExhausted)
        );
        let outcome = credential_refusal_outcome(&named, None, "xai").expect("a refusal");
        assert_eq!(
            serde_json::to_value(&outcome).unwrap(),
            json!({
                "accountRef": "acct-x",
                "credentialId": "apikey:xai",
                "resetsAtMs": null,
                "credentialRefusal": {
                    "providerId": "xai",
                    "credentialId": "apikey:xai",
                    "code": "billing_exhausted"
                }
            })
        );
        let unnamed = super::super::billing_exhausted_xai_no_account_error();
        assert_eq!(credential_refusal_outcome(&unnamed, None, "xai"), None);
    }

    /// BROCA's captured low-credit end of an anthropic-platform panel seat names its
    /// API key in the error, so that one key of the provider's pool is reported. The
    /// run's frozen `auth_selection` wins over the error's name when both are present.
    #[test]
    fn the_captured_low_credit_error_reports_its_one_pool_key() {
        let error = low_credit_fixture_error();
        assert_eq!(
            credential_refusal_kind(&error),
            Some(CredentialRefusalKind::BillingExhausted)
        );
        let expected = CredentialRefusal {
            provider_id: "anthropic-platform".into(),
            credential_id: "apikey:anthropic:example".into(),
            code: "billing_exhausted".into(),
        };
        let outcome = credential_refusal_outcome(&error, None, "anthropic-platform").unwrap();
        assert_eq!(outcome.credential_refusal.as_ref(), Some(&expected));
        assert_eq!(
            credential_refusal_outcome(
                &error,
                Some("apikey:anthropic:other"),
                "anthropic-platform"
            )
            .and_then(|outcome| outcome.credential_refusal)
            .map(|refusal| refusal.credential_id)
            .as_deref(),
            Some("apikey:anthropic:other"),
            "the run's frozen auth_selection wins"
        );
        // Without the error's credential_id, auth_selection names it.
        let mut unnamed = error.clone();
        unnamed.as_object_mut().unwrap().remove("credential_id");
        assert_eq!(
            credential_refusal_outcome(
                &unnamed,
                Some("apikey:anthropic:other"),
                "anthropic-platform"
            )
            .and_then(|outcome| outcome.credential_refusal)
            .map(|refusal| refusal.credential_id)
            .as_deref(),
            Some("apikey:anthropic:other")
        );
        // With neither, nothing is recorded.
        assert_eq!(
            credential_refusal_outcome(&unnamed, None, "anthropic-platform"),
            None
        );
    }

    /// Broca's OpenRouter golden: a 402 for a balance that affords fewer tokens than
    /// the request, class permanent. It is fenced like an empty balance, on the
    /// credential the run's `auth_selection` names.
    #[test]
    fn openrouter_credit_insufficient_reports_its_credential() {
        let status =
            super::super::decode_run_status_reply_for_test(credit_insufficient_fixture_result());
        assert_eq!(status.auth_selection.as_deref(), Some("apikey:openrouter"));
        let error = status.error.as_ref().unwrap();
        assert_eq!(
            credential_refusal_kind(error),
            Some(CredentialRefusalKind::CreditInsufficient)
        );
        let refusal =
            credential_refusal_outcome(error, status.auth_selection.as_deref(), "openrouter")
                .and_then(|outcome| outcome.credential_refusal);
        assert_eq!(
            refusal,
            Some(CredentialRefusal {
                provider_id: "openrouter".into(),
                credential_id: "apikey:openrouter".into(),
                code: CREDIT_INSUFFICIENT.into(),
            })
        );
    }

    #[test]
    fn an_organization_that_forbids_the_sign_in_refuses_the_credential() {
        let error = serde_json::json!({"class":"permanent", "provider_code":OAUTH_NOT_ALLOWED});
        let refusal = credential_refusal_outcome(&error, Some("oauth:anthropic:one"), "anthropic")
            .and_then(|outcome| outcome.credential_refusal)
            .unwrap();
        assert_eq!(refusal.credential_id, "oauth:anthropic:one");
        assert_eq!(refusal.code, OAUTH_NOT_ALLOWED);
    }

    /// Broca's re-pinned Anthropic API-key golden carries `auth_selection`, which
    /// core decodes from the status reply and reports.
    #[test]
    fn the_anthropic_apikey_golden_names_its_frozen_credential() {
        use sha2::{Digest, Sha256};
        let bytes: &[u8] = include_bytes!(
            "../../../prefrontal-core-module/tests/fixtures/broca/run_status.billing_exhausted_anthropic_apikey.json"
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "c003efaaf2dc4fc88d742c3fbe38da331f8d6912dab22d0ce243f7f478323b97"
        );
        let status =
            super::super::decode_run_status_reply_for_test(serde_json::from_slice(bytes).unwrap());
        assert_eq!(
            status.auth_selection.as_deref(),
            Some("apikey:anthropic:work")
        );
        let refusal = credential_refusal_outcome(
            status.error.as_ref().unwrap(),
            status.auth_selection.as_deref(),
            "anthropic",
        )
        .and_then(|outcome| outcome.credential_refusal)
        .unwrap();
        assert_eq!(refusal.credential_id, "apikey:anthropic:work");
        assert_eq!(refusal.code, "billing_exhausted");
    }
}
