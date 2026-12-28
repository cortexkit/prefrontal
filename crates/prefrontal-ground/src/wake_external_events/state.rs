use std::sync::atomic::{AtomicI64, AtomicU64};
use std::sync::{Arc, Mutex};

use prefrontal_core_store::AlfonsoCoreStore;

use crate::schedule_driver::{self, SchedulePassReport, ScheduleRetries};
use crate::status_line::StatusLineHolder;

/// Wake processing state. Every field remains private to this component.
#[derive(Clone)]
pub struct WakeExternalEvents {
    next_recovery_at: Arc<AtomicI64>,
    schedule_retries: Arc<Mutex<ScheduleRetries>>,
    status_line_holder: Arc<StatusLineHolder>,
    board_status_revision: Arc<AtomicU64>,
    board_status_epoch: Arc<AtomicU64>,
}

impl WakeExternalEvents {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("wake.schedule_retries", &self.schedule_retries);
        self.status_line_holder.held_memory(report);
    }
}

impl WakeExternalEvents {
    pub fn new() -> Self {
        Self {
            next_recovery_at: Arc::new(AtomicI64::new(i64::MAX)),
            schedule_retries: Default::default(),
            status_line_holder: Arc::new(StatusLineHolder::default()),
            board_status_revision: Arc::new(AtomicU64::new(0)),
            board_status_epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn run_schedule_pass(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        retry_interval_ms: i64,
        directory_for_session: impl FnMut(&str) -> Option<String>,
    ) -> Result<SchedulePassReport, String> {
        let mut retries = self
            .schedule_retries
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        schedule_driver::run_schedule_pass(
            store,
            now,
            retry_interval_ms,
            &mut retries,
            directory_for_session,
        )
    }

    /// Arm durable schedules and turn due occurrences into queued wake deliveries.
    /// Schedule producers have no per-row limit. Their returned
    /// counts tell the recovery driver whether to request another pass, rather
    /// than enforcing a shared work-item cap here.
    pub fn schedule_due_wakes(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
        retry_interval_ms: i64,
        directory_for_session: impl FnMut(&str) -> Option<String>,
    ) -> usize {
        match self.run_schedule_pass(store, now, retry_interval_ms, directory_for_session) {
            Ok(report) => {
                if let Some(next_fire_at) = report.next_fire_at {
                    self.note_next_recovery_at(next_fire_at);
                }
                report.fired
            }
            Err(error) => {
                eprintln!(
                    "[{}] WARN: wake schedule pass failed: {error}",
                    prefrontal_core::MODULE_ID
                );
                0
            }
        }
    }

    pub fn reset_next_recovery_at(&self) {
        self.next_recovery_at
            .store(i64::MAX, std::sync::atomic::Ordering::Release);
    }

    pub fn note_next_recovery_at(&self, at: i64) {
        self.next_recovery_at
            .fetch_min(at, std::sync::atomic::Ordering::AcqRel);
    }

    pub fn next_recovery_at(&self) -> Option<i64> {
        let at = self
            .next_recovery_at
            .load(std::sync::atomic::Ordering::Acquire);
        (at != i64::MAX).then_some(at)
    }

    pub fn status_line_holder(&self) -> &StatusLineHolder {
        self.status_line_holder.as_ref()
    }

    /// Publish the board review count without adding a GitHub event segment.
    pub fn publish_board_status_segment(
        &self,
        scope: String,
        text: String,
        ttl_ms: u64,
        now: i64,
    ) -> Result<(), String> {
        let revision = self
            .board_status_revision
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1);
        let echoed_epoch = self
            .board_status_epoch
            .load(std::sync::atomic::Ordering::SeqCst);
        let ack = self
            .status_line_holder()
            .publish_segment(
                &crate::status_line::StatusConnectionId::new("prefrontal-board-status"),
                "pfc",
                scope,
                text,
                ttl_ms,
                revision,
                (echoed_epoch != 0).then_some(echoed_epoch),
                u64::try_from(now).unwrap_or(0),
            )
            .map_err(|error| error.message)?;
        self.board_status_epoch
            .store(ack.epoch, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    pub fn status_line_holder_arc(&self) -> Arc<StatusLineHolder> {
        Arc::clone(&self.status_line_holder)
    }
}

#[cfg(test)]
mod tests {
    use super::WakeExternalEvents;

    #[test]
    fn wake_processing_state_stays_private_to_its_component() {
        let state = WakeExternalEvents::new();
        assert_eq!(state.next_recovery_at(), None);
    }

    #[test]
    fn board_status_line_keeps_review_count_without_github_text() {
        let state = WakeExternalEvents::new();
        state
            .publish_board_status_segment(
                "project:/project".to_owned(),
                crate::status_line::unreviewed_delivery_status_token(2),
                1_000,
                100,
            )
            .unwrap();
        let line = state
            .status_line_holder()
            .line(&["project:/project".to_owned()], 100)
            .unwrap();
        assert_eq!(line.line, "WK R2");
        assert!(!line.line.contains("GH"));
    }
}
