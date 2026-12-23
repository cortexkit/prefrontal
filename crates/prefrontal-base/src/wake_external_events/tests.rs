//! Wake-domain structural tests.

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::schedule_driver_contract::{
        DomainDriver, RecoveryBudget, RecoveryCompletion, RecoveryWake,
    };

    use super::super::{WakeExternalEvents, WakeExternalEventsCtx, WakeExternalEventsRecoverySeam};

    struct RecoveryContext(Arc<AtomicUsize>);

    impl WakeExternalEventsCtx for RecoveryContext {
        fn wake_external_events_now_ms(&self) -> i64 {
            42
        }
    }

    // The recovery seam's future-returning trait contract makes native async-fn syntax unavailable here.
    #[allow(clippy::manual_async_fn)]
    impl WakeExternalEventsRecoverySeam for RecoveryContext {
        fn recover_wake_schedule_rows(
            &self,
            _now: i64,
            budget: RecoveryBudget,
        ) -> impl std::future::Future<Output = usize> + Send {
            self.0
                .store(budget.work_item_limit().get(), Ordering::SeqCst);
            async { 1 }
        }
    }

    struct TimedRecoveryContext {
        wake: WakeExternalEvents,
    }

    impl WakeExternalEventsCtx for TimedRecoveryContext {
        fn wake_external_events_now_ms(&self) -> i64 {
            42
        }
    }

    impl WakeExternalEventsRecoverySeam for TimedRecoveryContext {
        async fn recover_wake_schedule_rows(&self, _: i64, _: RecoveryBudget) -> usize {
            self.wake.note_next_recovery_at(500);
            self.wake.note_next_recovery_at(400);
            0
        }
    }

    #[tokio::test]
    async fn wake_driver_forwards_a_finite_budget_through_its_narrow_recovery_seam() {
        let observed = Arc::new(AtomicUsize::new(0));
        let context = Arc::new(RecoveryContext(Arc::clone(&observed)));
        let wake = WakeExternalEvents::new();
        let mut driver = wake.recovery_driver(context);
        let result = driver
            .run_recovery_pass(RecoveryBudget::new(NonZeroUsize::new(3).unwrap()))
            .await;

        assert_eq!(driver.domain_name(), "wake_external_events");
        assert_eq!(observed.load(Ordering::SeqCst), 3);
        assert_eq!(driver.take_processed(), 1);
        assert_eq!(result.completion(), RecoveryCompletion::Complete);
    }

    #[tokio::test]
    async fn wake_driver_reports_the_earliest_domain_deadline() {
        let wake = WakeExternalEvents::new();
        let context = Arc::new(TimedRecoveryContext { wake: wake.clone() });
        let mut driver = wake.recovery_driver(context);

        let result = driver
            .run_recovery_pass(RecoveryBudget::new(NonZeroUsize::new(3).unwrap()))
            .await;

        assert_eq!(result.next_wake(), Some(RecoveryWake::WakeAt(400)));
    }
}
