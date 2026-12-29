//! Completed-delivery backfill scheduling.
//!
//! A completion re-arms the backfill for its own task, and the next recovery tick
//! re-checks only the re-armed tasks: no other task in the window can have become
//! a candidate without its own completion. The whole window is scanned on the
//! first tick after boot, after a pass that filled its batch, and every
//! DELIVERY_BACKFILL_BACKSTOP_MS. The backstop finds what no completion re-armed:
//! a result written by a pass that crashed before re-arming, a task still
//! finishing its terminal write when its re-check ran, and a probe retry whose
//! backoff has come due.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::{now_ms, schedule_driver_contract, ManagerRuntime, DELIVERY_BACKFILL_BACKSTOP_MS};
use crate::task_lifecycle::work_launch_items::COMPLETED_DELIVERY_BACKFILL_LIMIT;
use crate::task_lifecycle::DeliveryBackfillScope;

impl crate::task_lifecycle::TaskLifecycleRecoverySeam for ManagerRuntime {
    fn task_lifecycle_recovery_now_ms(&self) -> i64 {
        now_ms()
    }

    async fn run_completed_delivery_backfill_seam(&self, scope: DeliveryBackfillScope) -> usize {
        self.work
            .task_lifecycle_run_completed_delivery_backfill_for(scope)
            .await
    }
}

impl ManagerRuntime {
    /// Repair terminal work rows missing a tagged delivery block. Prefer the worker's complete
    /// declaration from the transcript; if the session is unavailable, synthesize the same tagged
    /// format from surviving git commit evidence. Process a bounded newest-first batch so older
    /// incomplete rows cannot monopolize recovery.
    pub async fn run_completed_delivery_backfill(&self) -> usize {
        self.work
            .task_lifecycle_run_completed_delivery_backfill()
            .await
    }

    /// Re-arm completed-delivery backfill for `task_id` after a result write that can make it
    /// a missing-delivery candidate.
    pub fn mark_completed_delivery_backfill_due(&self, task_id: &str) {
        self.delivery_backfill_rearmed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(task_id.to_owned());
    }

    fn completed_delivery_backfill_window_due(&self, now: i64) -> bool {
        if self.delivery_backfill_due.load(Ordering::Acquire) {
            return true;
        }
        let last = self.last_delivery_backfill_at.load(Ordering::Relaxed);
        last < 0 || now.saturating_sub(last) >= DELIVERY_BACKFILL_BACKSTOP_MS
    }

    fn completed_delivery_backfill_due(&self, now: i64) -> bool {
        self.completed_delivery_backfill_window_due(now)
            || !self
                .delivery_backfill_rearmed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty()
            || self
                .store
                .pending_delivery_captures(1)
                .is_ok_and(|tasks| !tasks.is_empty())
    }

    /// Launch the delivery-backfill driver when due. After a complete() pass this owner stays
    /// idle until a completion re-arms its task or DELIVERY_BACKFILL_BACKSTOP_MS elapses. A pass
    /// re-checks only the re-armed tasks unless the whole window is due, in which case the
    /// window scan covers the re-armed tasks too. The first tick after boot is eager.
    pub fn spawn_completed_delivery_backfill_if_due(self: &Arc<Self>, now: i64) -> bool {
        if !self.completed_delivery_backfill_due(now) {
            return false;
        }
        if self
            .delivery_backfill_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        let window = self.completed_delivery_backfill_window_due(now);
        let rearmed = std::mem::take(
            &mut *self
                .delivery_backfill_rearmed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        let scope = if window {
            self.delivery_backfill_due.store(false, Ordering::Release);
            self.last_delivery_backfill_at.store(now, Ordering::Relaxed);
            DeliveryBackfillScope::Window
        } else {
            DeliveryBackfillScope::Tasks(rearmed.into_iter().collect())
        };
        let rt = Arc::clone(self);
        let release = schedule_driver_contract::SingleFlightRelease::new(Arc::clone(
            &self.delivery_backfill_in_flight,
        ));
        tokio::spawn(async move {
            let _release = release;
            schedule_driver_contract::run_logging_panic("completed_delivery_backfill", async {
                let budget = schedule_driver_contract::RecoveryBudget::new(
                    std::num::NonZeroUsize::new(COMPLETED_DELIVERY_BACKFILL_LIMIT)
                        .expect("delivery backfill budget is non-zero"),
                );
                let mut driver =
                    crate::task_lifecycle::TaskLifecycle::recovery_driver(Arc::clone(&rt), scope);
                let result =
                    schedule_driver_contract::DomainDriver::run_recovery_pass(&mut driver, budget)
                        .await;
                if matches!(
                    result.completion(),
                    schedule_driver_contract::RecoveryCompletion::MoreWork { .. }
                ) {
                    rt.delivery_backfill_due.store(true, Ordering::Release);
                }
            })
            .await;
        });
        true
    }
}
