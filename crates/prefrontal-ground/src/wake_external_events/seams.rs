//! Narrow capabilities supplied by the composition root to wake/external-events.
//!
//! These traits name the existing wake operations. They do not return the
//! manager, a shared context, a mutex, a transport handle, or a broad effects
//! facade.

use crate::schedule_driver_contract::RecoveryBudget;

/// Provides the current time in milliseconds for wake recovery scheduling.
pub trait WakeExternalEventsCtx {
    fn wake_external_events_now_ms(&self) -> i64;
}

/// Bounded, domain-specific recovery operations supplied by the composition root.
///
/// Each method represents one bounded wake producer. The component owns
/// scheduling and passes one finite budget to every operation.
pub trait WakeExternalEventsRecoverySeam: WakeExternalEventsCtx + Send + Sync {
    fn recover_wake_schedule_rows(
        &self,
        now: i64,
        budget: RecoveryBudget,
    ) -> impl std::future::Future<Output = usize> + Send;
}
