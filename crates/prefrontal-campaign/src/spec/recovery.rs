//! Asynchronous, budgeted recovery driver for specification-owned rows.

use std::num::NonZeroUsize;
use std::sync::Arc;

use prefrontal_base::schedule_driver_contract::{
    DomainDriver, RecoveryBudget, RecoveryPassResult, RecoveryWake,
};

use super::{Spec, SpecRecoverySeam};

/// The driver owns the schedule contract for the spec dispatch and dead-graph
/// passes. Its seam is restricted to spec rows and receives a finite budget.
pub struct SpecRecoveryDriver<C> {
    context: Arc<C>,
    processed: usize,
}

impl Spec {
    pub fn recovery_driver<C>(&self, context: Arc<C>) -> SpecRecoveryDriver<C>
    where
        C: SpecRecoverySeam + 'static,
    {
        SpecRecoveryDriver {
            context,
            processed: 0,
        }
    }
}

impl<C> SpecRecoveryDriver<C> {
    pub fn take_processed(&mut self) -> usize {
        std::mem::take(&mut self.processed)
    }
}

impl<C> DomainDriver for SpecRecoveryDriver<C>
where
    C: SpecRecoverySeam + 'static,
{
    fn domain_name(&self) -> &'static str {
        "spec"
    }

    async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
        self.processed = self.context.run_spec_recovery_rows(budget).await;
        if self.processed >= budget.work_item_limit().get() {
            RecoveryPassResult::more_work(
                NonZeroUsize::new(1).expect("one remaining spec recovery item"),
                RecoveryWake::WakeAt(self.context.spec_recovery_now_ms()),
            )
        } else {
            RecoveryPassResult::complete()
        }
    }
}
