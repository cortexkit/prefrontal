use prefrontal_base::cause_answer::HealthCauses;
use subc_client_rs::HealthReport;

#[derive(Clone, Debug)]
pub struct HealthAssessment {
    pub report: HealthReport,
    pub causes: HealthCauses,
}

impl From<HealthReport> for HealthAssessment {
    fn from(report: HealthReport) -> Self {
        Self {
            report,
            causes: HealthCauses::default(),
        }
    }
}

impl From<HealthAssessment> for subc_client_rs::HealthAnswer {
    fn from(assessment: HealthAssessment) -> Self {
        Self::new(assessment.report).with_causes(assessment.causes.for_answer())
    }
}

impl prefrontal_base::lock_recovery::RefuseLock for HealthAssessment {
    fn refuse(error: prefrontal_base::lock_recovery::LockRecoveryError) -> Self {
        let mut assessment = Self::from(HealthReport::refuse(error));
        assessment
            .causes
            .push(prefrontal_core::causes::health::internal_fault());
        assessment
    }
}

// Say that agent coordination is working normally and no action is needed.
pub const HEALTHY_SUMMARY: &str = "Running normally";

pub fn healthy_report() -> HealthReport {
    HealthReport::ok().with_summary(Some(HEALTHY_SUMMARY.into()))
}
