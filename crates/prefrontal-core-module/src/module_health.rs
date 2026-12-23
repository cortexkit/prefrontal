use crate::boot_breaker::BreakerEvidence;
use crate::{live_upgrade, now_ms, AlfonsoCoreStore};
use serde_json::json;

pub(super) fn breaker_health_report(evidence: &BreakerEvidence) -> subc_client_rs::HealthReport {
    let now = now_ms();
    subc_client_rs::HealthReport {
        status: subc_client_rs::HealthStatus::Degraded,
        detail: Some(evidence.message(now)),
        metrics: Some(json!({
            "breakerActive": true,
            "bootError": evidence.boot_error,
            "attempts": evidence.attempts,
            "firstFailureAtMs": evidence.first_failure_at_ms,
            "firstFailureAgeMs": now.saturating_sub(evidence.first_failure_at_ms),
            "breakerTrippedAtMs": evidence.tripped_at_ms,
        })),
        summary: None,
    }
    // Say that repeated startup failures have put the module into read-only mode.
    .with_summary(Some(
        "Repeated failed starts tripped a safety stop; it serves only reads until restarted."
            .into(),
    ))
}

pub(super) fn augment_foreign_key_scan_health(
    report: &mut subc_client_rs::HealthReport,
    store: &AlfonsoCoreStore,
) {
    use prefrontal_core_store::foreign_keys::BackgroundOutcome;
    let Some(check) = store.background_foreign_key_report() else {
        return;
    };
    if !matches!(check.outcome, BackgroundOutcome::Incomplete(_)) {
        return;
    }
    let summary = check
        .failure_summary()
        .expect("incomplete scan has an error");
    // Say that the background check of saved data could not finish.
    live_upgrade::health::raise_to_degraded(report, "Its data check didn't finish.");
    match &mut report.detail {
        Some(detail) if !detail.contains(&summary) => {
            detail.push_str("; ");
            detail.push_str(&summary);
        }
        None => report.detail = Some(summary),
        _ => {}
    }
}
