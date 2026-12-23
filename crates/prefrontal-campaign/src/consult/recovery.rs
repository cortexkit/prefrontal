//! Asynchronous recovery driver over finite pages of consult-owned rows.

use std::num::NonZeroUsize;
use std::sync::Arc;

use prefrontal_base::schedule_driver_contract::{
    DomainDriver, RecoveryBudget, RecoveryPassResult, RecoveryWake,
};

use super::{Consult, ConsultRecoverySeam};

/// The consult driver owns scheduling of the consult row pass. The composition
/// root supplies only the explicitly named recovery seam.
pub struct ConsultRecoveryDriver<C> {
    context: Arc<C>,
    processed: usize,
}

impl Consult {
    pub fn recovery_driver<C>(&self, context: Arc<C>) -> ConsultRecoveryDriver<C>
    where
        C: ConsultRecoverySeam,
    {
        ConsultRecoveryDriver {
            context,
            processed: 0,
        }
    }
}

impl<C> ConsultRecoveryDriver<C> {
    pub fn take_processed(&mut self) -> usize {
        std::mem::take(&mut self.processed)
    }
}

impl<C> DomainDriver for ConsultRecoveryDriver<C>
where
    C: ConsultRecoverySeam,
{
    fn domain_name(&self) -> &'static str {
        "consult"
    }

    async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
        self.processed = self.context.run_consult_recovery_seam(budget).await;
        if let Some(next_action_at) = self.context.consult_recovery_next_action_ms() {
            // A complete scan returns the next actionable clock, never the number
            // of rows it visited. Idle live rows cannot ask for an immediate retry.
            let now = self.context.consult_recovery_now_ms();
            RecoveryPassResult::more_work(
                NonZeroUsize::new(1).expect("one live consult attempt"),
                RecoveryWake::WakeAt(next_action_at.max(now)),
            )
        } else {
            RecoveryPassResult::complete()
        }
    }
}
