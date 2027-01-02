//! The one decision for a runner's refusal of `session.send` or `session.read`: whether
//! core may make the same request again.
//!
//! The llm-runner contract decides retry permission by the refusal's `code` alone
//! ([`cortexkit_role_llm_runner::errors::is_retryable`]). A runner's `detail` members
//! (`class`, `cause`, a nested `routing_code` or `provider_code`) and its message describe
//! the refusal but never grant or veto a retry. Every other code, including runner-specific
//! codes such as `open_failed` and `variant_unsupported`, a code this build does not know
//! and the retired `credentials_unavailable`, is final for that request.
//! Inbox delivery also checks explicit proof that no message was written, independently of
//! the code's retry policy, before deciding whether to give the items back to the scheduler.
//!
//! The contract's [`cortexkit_role_llm_runner::errors::is_wait`] rule names codes for
//! unavailable accounts or routing capacity. Core holds those sends until admission can retry.
//!
//! Route-open refusals from the subc daemon (a module that is warming, reloading or not
//! registered) are not runner refusals: the transport judges them ([`daemon_route_refusal`]).

use super::SpendingWait;
use serde_json::Value;
use subc_protocol::ErrorBody;

pub const SPENDING_PLACEMENT_CHANGED: &str = "spending_placement_changed";

pub fn spending_placement_send_refusal(code: &str, detail: Option<&Value>) -> bool {
    code == "account_selection_final"
        && detail.is_some_and(|detail| detail["cause"] == SPENDING_PLACEMENT_CHANGED)
}

pub fn spending_placement_run_error(error: &Value) -> bool {
    error["provider_code"] == "account_selection_final"
        && error["cause"] == SPENDING_PLACEMENT_CHANGED
}

pub fn spending_placement_consumer_error(error: &super::LlmRunnerConsumerError) -> bool {
    matches!(error, super::LlmRunnerConsumerError::Module { method, code, detail, .. }
        if method == super::OP_SESSION_SEND && spending_placement_send_refusal(code, detail.as_ref()))
}

/// A retracted send never starts, so its items can be delivered by a new send.
pub(crate) fn send_retracted(code: &str) -> bool {
    code == cortexkit_role_llm_runner::errors::SEND_RETRACTED
}

/// The chat has a send with this ID, but it was taken back or carried other content. The
/// first send of a bundle takes its ID from the items, so a store put back from an older
/// copy can meet one. The next attempt has a new ID, so nothing else needs to wait.
pub fn send_id_spent(code: &str) -> bool {
    send_retracted(code) || code == cortexkit_role_llm_runner::errors::SEND_ID_REUSE
}

/// Model Runner up to 0.4.298 can refuse the exact repeat of a session's first send as "the
/// model differs" when only the plan names the model. It has the first one then, so the ID
/// isn't spent: sending the message again under a new one would deliver it twice.
pub fn repeat_refused_for_unnamed_model(error: &ErrorBody, request: Option<&Value>) -> bool {
    error.code == cortexkit_role_llm_runner::errors::SEND_ID_REUSE
        && error
            .detail
            .as_ref()
            .is_some_and(|detail| detail["field"] == "model")
        && request.is_some_and(|request| request.get("model").is_none())
}

/// Evidence from a refusal, not from the existence or terminal state of a run.
pub fn prewrite_refusal(code: &str, message: &str, detail: Option<&Value>) -> bool {
    if spending_placement_send_refusal(code, detail) {
        // The spending refusal settles separately. It must not enter the path
        // that returns a send for retry, whatever diagnostic text it carries.
        return false;
    }
    fn no_write_text(message: &str) -> bool {
        let message = message.to_ascii_lowercase();
        [
            "nothing was written",
            "no message was written",
            "message was not written",
        ]
        .iter()
        .any(|phrase| message.contains(*phrase))
    }

    fn no_write_detail(detail: &Value) -> bool {
        match detail {
            Value::String(text) => no_write_text(text),
            Value::Object(fields) => {
                fields.get("message_written").and_then(Value::as_bool) == Some(false)
                    || fields.values().any(no_write_detail)
            }
            Value::Array(entries) => entries.iter().any(no_write_detail),
            _ => false,
        }
    }

    (code == "routing_unavailable" && detail.and_then(|d| d["class"].as_str()) == Some("transient"))
        || no_write_text(message)
        || detail.is_some_and(no_write_detail)
}

/// A joining `session.send` cannot change frozen settings (llm-runner contract §9.3.3).
/// A refusal naming a conflicting setting writes nothing; a new request can
/// omit the setting and inherit it instead.
pub(crate) fn join_settings_refusal(code: &str, detail: Option<&Value>) -> bool {
    let Some(detail) = detail.filter(|_| code == "invalid_params") else {
        return false;
    };
    match detail["field"].as_str() {
        Some("route_decision_id" | "account_route" | "auth" | "model") => true,
        Some("service_tier") => detail["reason"] == "run_tier_fixed",
        _ => false,
    }
}

/// Only call for the run named by a failed send with no delivery receipt.
/// `run.status` carries the runner code as `error.provider_code`.
pub fn prewrite_run_refusal(error: &Value) -> Option<ErrorBody> {
    let body = admission_run_refusal(error)?;
    prewrite_refusal(&body.code, &body.message, body.detail.as_ref()).then_some(body)
}

/// Read a failed admission in the same shape as a direct send refusal. Run error
/// fields carry the timing hints at the top level, rather than under `detail`.
pub fn admission_run_refusal(error: &Value) -> Option<ErrorBody> {
    let code = error["provider_code"]
        .as_str()
        .or_else(|| error["code"].as_str())?;
    let mut detail = error["detail"].as_object().cloned().unwrap_or_default();
    detail.extend(
        error
            .as_object()?
            .iter()
            .filter(|(key, _)| *key != "detail")
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    Some(
        ErrorBody::new(code, error["message"].as_str().unwrap_or(code))
            .with_detail(Value::Object(detail)),
    )
}

/// Whether the runner's refusal `code` lets core send the same request again: a code the
/// contract lists as retryable, or one it lists as a work hold.
///
/// The contract also lists `catalog_withdrawn`, but only as the answer to a send that
/// recorded nothing. The same code ends a run that had already started, and callers here
/// ask about both, so a resend on the code alone could repeat a started turn. The
/// catalog policy holds that work instead, on typed evidence.
pub fn retryable_refusal_code(code: &str) -> bool {
    code != cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN
        && !owner_action_send_refusal(code)
        && (cortexkit_role_llm_runner::errors::is_retryable(code)
            || SpendingWait::from_code(code).is_some()
            || wait_refusal_code(code)
            || TRANSITIONAL_RETRYABLE.contains(&code))
}

/// The person switched the chat's program off in the settings. The same request
/// goes through once it is on again.
pub fn switched_off(error: &subc_protocol::ErrorBody) -> bool {
    use cortexkit_role_llm_runner::errors;
    error.code == errors::HARNESS_BROKEN
        && error
            .detail
            .as_ref()
            .is_some_and(|detail| detail["cause"] == errors::CAUSE_SWITCHED_OFF)
}

/// These session refusals cannot be repaired by resending the same request.
pub fn owner_action_send_refusal(code: &str) -> bool {
    matches!(
        code,
        "retention_conflict" | "scope_owner_mismatch" | "session_held_elsewhere"
    )
}

/// A released session name cannot be reused before this deadline.
pub fn session_release_deadline(code: &str, detail: Option<&Value>) -> Option<i64> {
    if code != super::session_retention::SESSION_RELEASED {
        return None;
    }
    detail?["delete_after_ms"].as_i64().filter(|at| *at >= 0)
}

pub(crate) const CREDENTIAL_VAULT_UNAVAILABLE: &str = "credential_vault_unavailable";

pub fn vault_admission_error(error: &Value, usage: Option<&Value>) -> bool {
    error["class"] == CREDENTIAL_VAULT_UNAVAILABLE
        && error["provider_code"] == CREDENTIAL_VAULT_UNAVAILABLE
        && !usage_has_run_steps(usage)
}

pub(crate) fn usage_has_run_steps(usage: Option<&Value>) -> bool {
    usage
        .and_then(|usage| usage["steps"].as_u64())
        .is_some_and(|steps| steps > 0)
}

/// What Model Runner calls a send for which AI Model Routing gave no usable answer.
pub const ROUTING_UNAVAILABLE: &str = "routing_unavailable";

const TRANSITIONAL_RETRYABLE: &[&str] = &[
    // Account routing gave Broca no decision in time, so nothing was written.
    ROUTING_UNAVAILABLE,
];

/// Whether an account refusal only says that AI Model Routing gave the runner no usable answer.
/// Model Runner names this condition either [`ROUTING_UNAVAILABLE`] or `account_selection_refused`
/// with one of these reasons. No account is used up then, and Routing is usually back within
/// seconds, so neither the long account wait nor its words fit. A `routing_code` of Routing's own
/// means that it did answer; the runner itself puts only `account_selection_unavailable` there.
pub fn routing_gave_no_answer(code: &str, detail: Option<&Value>) -> bool {
    code == "account_selection_refused"
        && detail.is_some_and(|detail| {
            detail["class"] != "permanent"
                && matches!(
                    detail["routing_code"].as_str(),
                    None | Some("account_selection_unavailable")
                )
                && matches!(
                    detail["reason"].as_str(),
                    Some("unreachable" | "no_decision_within_budget" | "invalid_pick")
                )
        })
}

/// Whether the runner's refusal `code` means waiting for a provider account: the same send
/// is kept and made again once an account may be free, never failed. Keyed on the outer
/// code only. Once a code qualifies, its `detail` (a nested routing code, retry hints,
/// reset times, account refs) may shape when and how long core waits, never whether it
/// waits.
pub fn account_wait_code(code: &str) -> bool {
    cortexkit_role_llm_runner::errors::is_account_wait(code)
}

/// Whether admission must wait for an account or a routing slot.
pub fn wait_refusal_code(code: &str) -> bool {
    SpendingWait::from_code(code).is_none() && cortexkit_role_llm_runner::errors::is_wait(code)
}

/// Whether the runner looked for the message's model or its provider's sign-in and found
/// none, which it does before a run's first request.
pub fn unusable_model_code(code: &str) -> bool {
    matches!(code, "model_unknown" | "provider_not_signed_in")
}

/// The runner's refusal code says whether a retry is allowed, not whether an
/// inbox hold covers one item or the whole agent.
/// Malformed parameters and unsupported/oversized media belong to the refused
/// send, so another item's valid body may still reach the same session. Other
/// final codes, including unknown ones and session context ceilings, conservatively
/// hold the agent: changing the body is not known to repair the session.
pub fn item_local_send_refusal(code: &str) -> bool {
    use cortexkit_role_llm_runner::errors::{INVALID_PARAMS, MEDIA_TOO_LARGE, MEDIA_UNSUPPORTED};
    matches!(code, INVALID_PARAMS | MEDIA_TOO_LARGE | MEDIA_UNSUPPORTED)
}

/// Whether a module error came from the subc daemon's route, not from the runner: the
/// route.open refusal core maps to a module error, or the daemon's own codes for a target
/// it cannot reach right now. The transport decides those; this rule does not.
pub fn daemon_route_refusal(method: &str, code: &str) -> bool {
    method == "route.open"
        || matches!(
            code,
            "module_warming"
                | "module_reloading"
                | "module_restarting"
                | "module_unavailable"
                | "module_not_found"
                | "module_timeout"
                | "target_unavailable"
                | "unknown_module"
        )
}

pub(super) fn daemon_call_refusal(error: &subc_client_rs::CallError) -> Option<&ErrorBody> {
    crate::route_open::refusal_body(error).or_else(|| match error {
        subc_client_rs::CallError::Module(body) if daemon_route_refusal("", &body.code) => {
            Some(body)
        }
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prewrite_send_refusal_requires_a_specific_code_or_no_write_evidence() {
        use serde_json::json;
        let transient = json!({"class":"transient"});
        assert!(prewrite_refusal(
            "routing_unavailable",
            "no decision",
            Some(&transient)
        ));
        assert!(!prewrite_refusal("other", "no decision", Some(&transient)));
        assert!(prewrite_refusal("other", "No message was written", None));
        for detail in [
            json!({"reason":"nothing was written"}),
            json!({"message_written":false}),
        ] {
            assert!(prewrite_refusal("other", "refused", Some(&detail)));
        }
        assert!(!prewrite_refusal(
            "other",
            "failed",
            Some(&json!({"message_written":true}))
        ));
    }

    #[test]
    fn only_a_silent_routing_makes_an_account_refusal_a_short_wait() {
        use serde_json::json;
        let silent = |code: &str, detail: Value| routing_gave_no_answer(code, Some(&detail));
        for reason in ["unreachable", "no_decision_within_budget", "invalid_pick"] {
            let detail = json!({"reason": reason, "class": "transient", "retry_after_secs": 5});
            assert!(
                silent("account_selection_refused", detail.clone()),
                "{reason}"
            );
            assert!(!silent("account_limit_exhausted", detail), "{reason}");
        }
        for detail in [
            json!({"reason": "accounts_blocked", "class": "transient"}),
            json!({"reason": "unreachable", "class": "permanent"}),
            json!({"reason": "unreachable", "routing_code": "no_route", "class": "transient"}),
            json!({"class": "transient"}),
        ] {
            assert!(
                !silent("account_selection_refused", detail.clone()),
                "{detail}"
            );
        }
        assert!(!routing_gave_no_answer("account_selection_refused", None));
    }

    /// Model Runner's old and new answer to the same condition, and the worker's wait under the
    /// new one: the named seconds.
    #[test]
    fn broca_silent_routing_recordings_are_read_as_a_short_wait() {
        for (before, after) in [
            (
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/before/routing_unavailable.unreachable.json").as_slice(),
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/after/routing_unavailable.unreachable.json").as_slice(),
            ),
            (
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/before/routing_unavailable.no_decision_within_budget.json"),
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/after/routing_unavailable.no_decision_within_budget.json"),
            ),
            (
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/before/routing_unavailable.invalid_pick.json"),
                include_bytes!("../../../../test-vectors/broca-silent-routing-v1/after/routing_unavailable.invalid_pick.json"),
            ),
        ] {
            let before: ErrorBody = serde_json::from_slice(before).unwrap();
            let after: ErrorBody = serde_json::from_slice(after).unwrap();
            assert_eq!(before.code, ROUTING_UNAVAILABLE);
            assert!(retryable_refusal_code(&before.code) && retryable_refusal_code(&after.code));
            assert!(routing_gave_no_answer(&after.code, after.detail.as_ref()));
            let wait =
                crate::routing_wait::refusal_account_wait(&after.code, after.detail.as_ref(), 10, 0)
                    .unwrap();
            assert_eq!(wait.retry_at, 5_010, "{}", after.message);
        }
    }

    #[test]
    fn join_settings_refusals_do_not_include_unrelated_invalid_params() {
        use serde_json::json;
        for field in ["route_decision_id", "account_route", "auth", "model"] {
            let detail = json!({"field":field});
            assert!(join_settings_refusal("invalid_params", Some(&detail)));
            assert!(!join_settings_refusal("provider_error", Some(&detail)));
        }
        assert!(join_settings_refusal(
            "invalid_params",
            Some(&json!({"field":"service_tier","reason":"run_tier_fixed"}))
        ));
        for detail in [
            json!({"field":"service_tier","reason":"unsupported_tier"}),
            json!({"field":"prompt"}),
            json!(null),
        ] {
            assert!(!join_settings_refusal("invalid_params", Some(&detail)));
        }
        assert!(!join_settings_refusal("invalid_params", None));
    }

    #[test]
    fn retry_permission_follows_the_contract_code_lists_only() {
        for code in [
            "transient",
            "fetch_unavailable",
            "scope_not_synced",
            "session_released",
            "fork_busy",
            "fork_account_held",
            "account_selection_refused",
            "account_limit_exhausted",
            "concurrency_full",
            "routing_unavailable",
        ] {
            assert!(retryable_refusal_code(code), "{code}");
        }
        for code in [
            "open_failed",
            "variant_unsupported",
            "credentials_unavailable",
            "invalid_params",
            "budget_denied",
            "an_unknown_runner_code",
            // Routing's own codes reach core only inside a runner refusal's detail; as an
            // outer code they are not the runner's, and Broca's final account refusal is
            // neither retryable nor a wait.
            "account_pool_exhausted",
            "account_selection_final",
        ] {
            assert!(!retryable_refusal_code(code), "{code}");
        }
        for code in ["spend_check_unavailable", "spending_unsettled"] {
            assert!(retryable_refusal_code(code));
            assert!(!wait_refusal_code(code));
        }
    }
}
