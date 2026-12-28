use super::{panel_shortfall_causes, LlmAttemptRecord, PanelMember};
use cortexkit_role_routing::errors::Refusal;
use prefrontal_base::routing_cooldown::terminal_select_request_refusal;
use prefrontal_base::routing_wait::{
    cause_ends_by_itself, is_routing_outage, review_account_reset_at, review_panel_shortfall_error,
    routing_timestamp_ms, RoutingWait,
};
use serde_json::{json, Value};

pub(crate) fn panel_model_wait_error(shortfall: Option<&Value>) -> Option<String> {
    let shortfall = shortfall?;
    if matches!(
        shortfall["code"].as_str(),
        Some("diversity_unmeetable" | "package_unmeetable")
    ) {
        return None;
    }
    let causes = panel_shortfall_causes(Some(shortfall))
        .filter_map(panel_blocker)
        .collect::<Vec<_>>();
    let expected = causes.iter().filter_map(|cause| cause.expected_at).min();
    let mut models = Vec::new();
    for model in causes.iter().filter_map(|cause| cause.model.as_ref()) {
        if !models.contains(model) {
            models.push(model.clone());
        }
    }
    let first = causes
        .into_iter()
        .min_by_key(|cause| cause.retry_at.unwrap_or(u64::MAX))?;
    review_panel_shortfall_error(
        &first.reason,
        first.refusal,
        first.retry_at,
        expected,
        &models,
    )
}

struct PanelBlocker {
    model: Option<String>,
    reason: String,
    refusal: Option<Refusal>,
    retry_at: Option<u64>,
    expected_at: Option<u64>,
}

fn panel_blocker(cause: &Value) -> Option<PanelBlocker> {
    let panel_timestamp = |field: &str| {
        routing_timestamp_ms(&cause[field])
            .filter(|at| *at > 0)
            .map(|at| at as u64)
    };
    let hint = ["reset_at_ms", "retryAtMs"]
        .iter()
        .filter_map(|field| panel_timestamp(field))
        .min();
    let mut refusal = serde_json::from_value::<Refusal>(cause["detail"].clone()).ok();
    if let Some(refusal) = refusal.as_mut() {
        if let Some(at) = hint {
            refusal.detail.insert("reset_at_ms".into(), json!(at));
        }
    }
    // Panel causes may name a model or a slot, but don't carry a separate
    // statement of eligibility for that model. Routing supplies the cause.
    let panel_reason = cause["reason"].as_str().unwrap_or_default();
    let nested_reason = refusal
        .as_ref()
        .and_then(|refusal| refusal.detail.get("reason"))
        .and_then(Value::as_str);
    let nested_blockers = refusal
        .as_ref()
        .and_then(|refusal| refusal.detail.get("blockingCauses"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten();
    let reason = nested_blockers
        .filter_map(|blocker| blocker["reason"].as_str())
        .chain(nested_reason)
        .chain([panel_reason])
        .find(|reason| cause_ends_by_itself(reason))
        .unwrap_or(panel_reason);
    let expected_at = refusal
        .as_ref()
        .and_then(review_account_reset_at)
        .or_else(|| {
            cause_ends_by_itself(reason)
                .then(|| panel_timestamp("resetAtMs"))
                .flatten()
        })
        .or_else(|| {
            // For a used-up account this field is the account's reset. For a backoff or a
            // full model it's only the next try, which would promise too much.
            matches!(reason, "quota_exhausted" | "subscription_reserve")
                .then(|| panel_timestamp("reset_at_ms"))
                .flatten()
        });
    let retry_at = hint
        .or_else(|| refusal.as_ref().and_then(Refusal::wait_until_ms))
        .or(expected_at);
    let recoverable = retry_at.is_some() || cause_ends_by_itself(reason);
    let reason = reason.to_owned();
    recoverable.then_some(PanelBlocker {
        model: cause["model"].as_str().map(str::to_owned),
        reason,
        refusal,
        retry_at,
        expected_at,
    })
}

pub(super) fn replacement_capacity_error(record: &Value) -> Option<String> {
    let last = record["history"].as_array()?.last()?;
    (last["cause"] == "no_candidate")
        .then(|| panel_model_wait_error(last.get("detail")))
        .flatten()
}

pub(crate) fn selection_wait_error(error: &str) -> bool {
    is_routing_outage(error)
        || RoutingWait::select_for_review(error, 0, None)
            .is_some_and(|wait| wait.review_hold.is_some())
}

pub(crate) fn account_seat_budget_spent(attempt: &LlmAttemptRecord, now: i64) -> bool {
    super::attempt_error_code(attempt).as_deref() == Some(super::ACCOUNT_PAUSE_EXCEEDS_DEADLINE)
        || RoutingWait::from_error_json(attempt.error_json.as_deref()).is_some_and(|wait| {
            (wait.deadline <= now || wait.retry_at > wait.deadline)
                && (prefrontal_base::routing_wait::account_refusal_code(&wait.reason)
                    || wait.is_selection_readiness_wait()
                    || matches!(
                        wait.reason.as_str(),
                        "concurrency_full"
                            | "no_route"
                            | "pin_unavailable"
                            | "quota_or_cooldown_exhausted"
                    ))
        })
}

/// A request refusal ends selection. Otherwise an admissible replacement wins
/// over a wait, and an empty seat retries at the earliest available reset.
pub(crate) fn finish_reseat(
    reseat: Result<Option<PanelMember>, String>,
    refusals: impl IntoIterator<Item = String>,
) -> Result<Option<PanelMember>, String> {
    if matches!(&reseat, Err(error) if terminal_select_request_refusal(error).is_some())
        || matches!(reseat, Ok(Some(_)))
    {
        return reseat;
    }
    match refusals
        .into_iter()
        .chain(reseat.err())
        .filter_map(|error| {
            let at = if is_routing_outage(&error) {
                0
            } else {
                RoutingWait::select_for_review(&error, 0, None)?.review_hold?;
                RoutingWait::select(&error, 0, i64::MAX).map_or(i64::MAX, |wait| wait.retry_at)
            };
            Some((at, error))
        })
        .min_by_key(|(at, _)| *at)
    {
        Some((_, error)) => Err(error),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn short_panel(reason: &str, reset: i64) -> Value {
        json!({"code":"floor_unmeetable", "detail":{
        "message":"only 1 of 4 requested panel slots can be filled", "package_tokens":1018,
        "causes":[
            {"model":"lab/painter", "reason":"not_chat_model:image"},
            {"model":"lab/small", "reason":"below_iq_floor"},
            {"model":"lab/offline", "reason":"unavailable", "detail":"no runner serves it"},
            {"model":"lab/reviewer", "reason":reason, "reset_at_ms":reset,
             "detail":"no live account has weekly quota above its keep-free margin"},
        ]}})
    }

    #[test]
    fn a_short_panel_names_only_the_models_without_quota_and_their_reset() {
        let now = 1_800_000_000_000_i64;
        let reset = now + 16 * 3_600_000;
        let error = panel_model_wait_error(Some(&short_panel("quota_exhausted", reset))).unwrap();
        let wait = RoutingWait::select_for_review(&error, now, None).unwrap();
        let hold = wait.review_hold.clone().unwrap();
        assert_eq!(hold.blocked_models, ["lab/reviewer"]);
        assert_eq!(hold.routing_expected_at_ms, Some(reset));
        let stored = RoutingWait::from_error_json(Some(&wait.error_json())).unwrap();
        assert_eq!(stored, wait);
    }

    #[test]
    fn a_backoff_names_its_model_but_promises_no_time() {
        let now = 1_800_000_000_000_i64;
        let error =
            panel_model_wait_error(Some(&short_panel("backoff_active", now + 60_000))).unwrap();
        let hold = RoutingWait::select_for_review(&error, now, None)
            .unwrap()
            .review_hold
            .unwrap();
        assert_eq!(hold.blocked_models, ["lab/reviewer"]);
        assert_eq!(hold.routing_expected_at_ms, None);
    }

    #[test]
    fn panel_uses_decimal_account_reset_when_no_earlier_retry_hint_is_given() {
        let now = 1_800_001_740_000_i64;
        let reset = 1_800_001_800_000_i64;
        let shortfall = json!({"code":"size_reduced", "causes":[
            {"model":"lab/panel-model", "reason":"subscription_reserve", "resetAtMs":reset as f64}
        ]});
        let error = panel_model_wait_error(Some(&shortfall)).unwrap();
        let wait = RoutingWait::select_for_review(&error, now, None).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(
            wait.review_hold.unwrap().routing_expected_at_ms,
            Some(reset)
        );
    }
}
