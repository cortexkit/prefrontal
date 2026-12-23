//! Asynchronous, budgeted recovery driver for completed-delivery backfill.
//!
//! Transcript reads against missing owners are timeout-heavy, so this owner has
//! its own due-aware driver instead of running inside the residual recovery timer.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::schedule_driver_contract::{
    DomainDriver, RecoveryBudget, RecoveryPassResult, RecoveryWake,
};

/// Which completed tasks one delivery-backfill pass judges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryBackfillScope {
    /// Every completed task in the backfill window, newest first, one bounded page.
    Window,
    /// Only these tasks, each re-armed by its own completion. Another task in the window
    /// becomes a candidate only through its own completion, a probe retry coming due or a
    /// pass that crashed before re-arming; the periodic window scan covers the last two.
    Tasks(Vec<String>),
}

/// Delivery backfill receives only this named seam from the composition root.
pub trait TaskLifecycleRecoverySeam: Send + Sync + 'static {
    fn task_lifecycle_recovery_now_ms(&self) -> i64;

    fn run_completed_delivery_backfill_seam(
        &self,
        scope: DeliveryBackfillScope,
    ) -> impl Future<Output = usize> + Send;
}

/// Unit marker so the composition root can mint a driver without a domain component.
pub struct TaskLifecycle;

/// Driver for the bounded completed-delivery backfill page.
pub struct TaskLifecycleRecoveryDriver<C> {
    context: Arc<C>,
    scope: DeliveryBackfillScope,
    processed: usize,
}

impl TaskLifecycle {
    pub fn recovery_driver<C>(
        context: Arc<C>,
        scope: DeliveryBackfillScope,
    ) -> TaskLifecycleRecoveryDriver<C>
    where
        C: TaskLifecycleRecoverySeam,
    {
        TaskLifecycleRecoveryDriver {
            context,
            scope,
            processed: 0,
        }
    }
}

impl<C> DomainDriver for TaskLifecycleRecoveryDriver<C>
where
    C: TaskLifecycleRecoverySeam,
{
    fn domain_name(&self) -> &'static str {
        "task-lifecycle"
    }

    async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
        self.processed = self
            .context
            .run_completed_delivery_backfill_seam(self.scope.clone())
            .await;
        if self.processed >= budget.work_item_limit().get() {
            RecoveryPassResult::more_work(
                NonZeroUsize::new(1).expect("one remaining delivery-backfill item"),
                RecoveryWake::WakeAt(self.context.task_lifecycle_recovery_now_ms()),
            )
        } else {
            RecoveryPassResult::complete()
        }
    }
}
