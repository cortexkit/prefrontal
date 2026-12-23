use super::*;

/// An exhausted account leaves model health neutral because the model's other
/// accounts may still have room. A quota wall on the whole model installs its
/// known refill time. A billing wall keeps the ordinary model-failure outcome.
pub(super) fn quota_wall_outcome(
    quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
    now: i64,
) -> Option<RouteOutcome> {
    if quota.is_billing_wall() {
        return None;
    }
    if quota.account_scoped {
        return Some(RouteOutcome::Interrupted);
    }
    quota
        .retry_after_secs(now)
        .map(|retry_after_secs| RouteOutcome::QuotaExhausted { retry_after_secs })
}
