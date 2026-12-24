use crate::boot_breaker::BreakerEvidence;
use crate::{live_upgrade, now_ms, AlfonsoCoreStore};
use serde_json::json;
#[cfg(target_os = "macos")]
use serde_json::Value;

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
    .with_summary(Some(
        if evidence.store_damaged {
            // Say that damage in the store has put the module into read-only mode.
            "Its store is damaged, so it only reads. Run ck doctor to see what is wrong."
        } else {
            // Say that repeated startup failures have put the module into read-only mode.
            "Repeated failed starts tripped a safety stop, so it only reads. Run ck doctor or install a newer version; restarting alone doesn't help."
        }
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

/// Informational: whether this process creates children with posix_spawn
/// (no fork of core) while disclaiming core's macOS TCC permission
/// responsibility for them (true), or every spawn takes prefrontal-process's
/// forking fallback because its once-per-process binding check or a later
/// child check failed (false). Both routes make each child responsible for
/// its own permission requests, so this never changes the health status. It
/// reads the answer cached at boot and never runs the check itself, so the
/// health path spawns nothing; before the check has run it reports "unknown".
pub(super) fn augment_spawn_route(report: &mut subc_client_rs::HealthReport) {
    #[cfg(target_os = "macos")]
    {
        let metrics = report.metrics.get_or_insert_with(|| json!({}));
        metrics["disclaimed_spawn"] = json!({
            "native_route_verified": spawn_route_value(prefrontal_process::native_route_status())
        });
    }
    #[cfg(not(target_os = "macos"))]
    let _ = report;
}

#[cfg(target_os = "macos")]
fn spawn_route_value(status: Option<bool>) -> Value {
    status.map_or_else(|| json!("unknown"), |verified| json!(verified))
}

#[cfg(test)]
#[path = "spawn_route_health_tests.rs"]
mod spawn_route_health_tests;
