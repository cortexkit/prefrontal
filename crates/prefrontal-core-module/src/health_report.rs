use subc_client_rs::HealthReport;

// Say that agent coordination is working normally and no action is needed.
pub(crate) const HEALTHY_SUMMARY: &str = "Running normally";

pub fn healthy_report() -> HealthReport {
    HealthReport::ok().with_summary(Some(HEALTHY_SUMMARY.into()))
}
