//! Asynchronous, finite scheduling for wake producers.

use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::schedule_driver_contract::{
    DomainDriver, RecoveryBudget, RecoveryPassResult, RecoveryWake,
};

use super::{WakeExternalEvents, WakeExternalEventsRecoverySeam};

/// Wake recovery schedules timer production without borrowing composition-root state.
pub struct WakeExternalEventsRecoveryDriver<C> {
    component: WakeExternalEvents,
    context: Arc<C>,
    processed: usize,
}

impl WakeExternalEvents {
    pub fn recovery_driver<C>(&self, context: Arc<C>) -> WakeExternalEventsRecoveryDriver<C>
    where
        C: WakeExternalEventsRecoverySeam + 'static,
    {
        WakeExternalEventsRecoveryDriver {
            component: self.clone(),
            context,
            processed: 0,
        }
    }
}

impl<C> WakeExternalEventsRecoveryDriver<C> {
    pub fn take_processed(&mut self) -> usize {
        std::mem::take(&mut self.processed)
    }
}

impl<C> DomainDriver for WakeExternalEventsRecoveryDriver<C>
where
    C: WakeExternalEventsRecoverySeam + 'static,
{
    fn domain_name(&self) -> &'static str {
        "wake_external_events"
    }

    async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
        let now = self.context.wake_external_events_now_ms();
        self.component.reset_next_recovery_at();
        self.processed = self.context.recover_wake_schedule_rows(now, budget).await;

        let next_wake = if self.processed >= budget.work_item_limit().get() {
            Some(now)
        } else {
            self.component.next_recovery_at()
        };
        match next_wake {
            Some(at) => RecoveryPassResult::more_work(
                NonZeroUsize::new(1).expect("one remaining wake recovery item"),
                RecoveryWake::WakeAt(at),
            ),
            None => RecoveryPassResult::complete(),
        }
    }
}
