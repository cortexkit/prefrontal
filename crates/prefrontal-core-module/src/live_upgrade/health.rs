use prefrontal_core::causes::{health as cause, Cause};
use prefrontal_core_module::health_report::HealthAssessment;
use subc_client_rs::{HealthReport, HealthStatus};

use super::{Lifecycle, Ordering};

pub(super) const RECONNECTING_DETAIL: &str =
    "reconnecting to the daemon after its upgrade; calls are held until the reconnect finishes";

// The refresher runs every second. Allow a long lock wait before reporting a stall.
const HEALTH_CACHE_STALE_MS: i64 = 20_000;

impl Lifecycle {
    pub(crate) fn augment_health(&self, mut assessment: HealthAssessment) -> HealthAssessment {
        if self.reconnecting.load(Ordering::Acquire) {
            // Say that requests are being held while the module reconnects after an upgrade.
            raise_to_degraded(
                &mut assessment,
                "Reconnecting after an update of the CortexKit service.",
                cause::service_reconnecting(),
            );
            append_detail(&mut assessment.report, RECONNECTING_DETAIL);
        }
        assessment
    }
}

pub(crate) fn cached_report(cached: Option<(i64, HealthAssessment)>, now: i64) -> HealthAssessment {
    let Some((computed_at, mut assessment)) = cached else {
        // First probe after boot, before the refresher's first pass.
        return prefrontal_core_module::health_report::healthy_report().into();
    };
    // Cache age is local to the process and independent of the wire's readiness.
    let age = now.saturating_sub(computed_at);
    if age > HEALTH_CACHE_STALE_MS {
        // A stale report cannot speak for current conditions. Keep a failing verdict.
        if assessment.report.status != HealthStatus::Failing {
            assessment.report.status = HealthStatus::Degraded;
            // Say that a current health assessment is unavailable.
            assessment.report.summary = Some("Its health report has stopped updating.".into());
            assessment.causes.prioritize(cause::health_outdated());
        } else {
            assessment.causes.push(cause::health_outdated());
        }
        append_detail(
            &mut assessment.report,
            &format!(
                "health refresher stalled: last report computed {}s ago",
                age / 1_000
            ),
        );
    }
    assessment
}

pub(crate) fn raise_to_degraded(assessment: &mut HealthAssessment, summary: &str, cause: Cause) {
    if assessment.report.status == HealthStatus::Ok {
        assessment.report.status = HealthStatus::Degraded;
        assessment.report.summary = Some(summary.into());
        assessment.causes.prioritize(cause);
    } else {
        assessment.causes.push(cause);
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
