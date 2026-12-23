use prefrontal_core_store::{
    change_feed::{ChangeSubscription, ChangeWake},
    room_hub::RoomHubPass,
    AlfonsoCoreStore,
};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Notify, time::Instant};

pub struct RoomHubChanges {
    changes: ChangeSubscription,
    ready: Arc<Notify>,
}

impl RoomHubChanges {
    pub const BACKSTOP: Duration = Duration::from_secs(30);

    /// Coalesce recipient and tenure changes into one wake-resolution pass per gap.
    pub const WAKE_RESOLUTION_GAP: Duration = Duration::from_secs(1);

    pub fn new(store: &AlfonsoCoreStore, pass: RoomHubPass) -> Self {
        let changes = store.change_feed().subscribe(Some(pass.input_tables()));
        let ready = Arc::new(Notify::new());
        let wake = Arc::clone(&ready);
        changes.set_waker(Arc::new(move || wake.notify_one()));
        Self { changes, ready }
    }

    /// Clear earlier commits before a full pass, never after the last read.
    /// A commit during the pass has to wake another one if its read missed it.
    pub fn begin_pass(&self) {
        self.changes.take();
    }

    pub async fn wait_until(&self, deadline: Instant) {
        self.take_until(deadline).await;
    }

    async fn take_until(&self, deadline: Instant) -> Option<ChangeWake> {
        // A notification permit can outlive the change it signalled. Use the
        // feed's pending state rather than treating each permit as new work.
        loop {
            if let Some(changes) = self.changes.take() {
                return Some(changes);
            }
            if Instant::now() >= deadline
                || tokio::time::timeout_at(deadline, self.ready.notified())
                    .await
                    .is_err()
            {
                return None;
            }
        }
    }

    /// Wait for the next pass of a loop whose last pass started at
    /// `pass_started`: no sooner than `gap` after that start, then until a
    /// commit arrives or `deadline`. Commits made during the gap stay pending
    /// in the feed, so they start the next pass as soon as the gap ends.
    pub async fn wait_after_gap(
        &self,
        pass_started: Instant,
        gap: Duration,
        deadline: Instant,
    ) -> Option<ChangeWake> {
        tokio::time::sleep_until(pass_started + gap).await;
        self.take_until(deadline).await
    }
}

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod tests;
