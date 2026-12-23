use subc_client_rs::{HealthReport, HealthStatus};

use super::{Lifecycle, Ordering};

pub(super) const RECONNECTING_DETAIL: &str =
    "reconnecting to the daemon after its upgrade; calls are held until the reconnect finishes";

// The refresher runs every second. Allow a long lock wait before reporting a stall.
const HEALTH_CACHE_STALE_MS: i64 = 20_000;

impl Lifecycle {
    pub(crate) fn augment_health(&self, mut report: HealthReport) -> HealthReport {
        if self.reconnecting.load(Ordering::Acquire) {
            // Say that requests are being held while the module reconnects after an upgrade.
            raise_to_degraded(
                &mut report,
                "Reconnecting after an update of the CortexKit service.",
            );
            append_detail(&mut report, RECONNECTING_DETAIL);
        }
        report
    }
}

pub(crate) fn cached_report(cached: Option<(i64, HealthReport)>, now: i64) -> HealthReport {
    let Some((computed_at, mut report)) = cached else {
        // First probe after boot, before the refresher's first pass.
        return prefrontal_core_module::health_report::healthy_report();
    };
    // Cache age is local to the process and independent of the wire's readiness.
    let age = now.saturating_sub(computed_at);
    if age > HEALTH_CACHE_STALE_MS {
        // A stale report cannot speak for current conditions. Keep a failing verdict.
        if report.status != HealthStatus::Failing {
            report.status = HealthStatus::Degraded;
            // Say that a current health assessment is unavailable.
            report.summary = Some("Its health report has stopped updating.".into());
        }
        append_detail(
            &mut report,
            &format!(
                "health refresher stalled: last report computed {}s ago",
                age / 1_000
            ),
        );
    }
    report
}

pub(crate) fn raise_to_degraded(report: &mut HealthReport, summary: &str) {
    if report.status == HealthStatus::Ok {
        report.status = HealthStatus::Degraded;
        report.summary = Some(summary.into());
    }
}

fn append_detail(report: &mut HealthReport, cause: &str) {
    match &mut report.detail {
        Some(detail) => {
            detail.push_str("; ");
            detail.push_str(cause);
        }
        None => report.detail = Some(cause.into()),
    }
}
