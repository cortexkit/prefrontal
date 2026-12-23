use super::{now_ms, publisher};
use cortexkit_bus_naming::AccountNames;
use prefrontal_core_store::{change_feed::ChangeSubscription, AlfonsoCoreStore};
use std::{sync::Arc, time::Duration};
use tokio::{sync::Notify, time::Instant};

const SERVICE_INTERVAL: Duration = Duration::from_millis(250);
const IDLE_BACKSTOP: Duration = Duration::from_secs(30);

pub(super) struct OutboxPass {
    enqueues: ChangeSubscription,
    wake: Arc<Notify>,
    retries: publisher::FamilyRetries,
    drained: bool,
    next_pass: Instant,
    deferred_at: Option<i64>,
}

impl OutboxPass {
    pub(super) fn new(store: &AlfonsoCoreStore, now: Instant) -> Self {
        // Subscribe before the first drain. A commit between a later empty read
        // and sleep leaves both a pending enqueue and a Notify permit.
        let enqueues = store.change_feed().subscribe_outbox_enqueues();
        let wake = Arc::new(Notify::new());
        let notify = Arc::clone(&wake);
        enqueues.set_waker(Arc::new(move || notify.notify_one()));
        Self {
            enqueues,
            wake,
            retries: publisher::FamilyRetries::default(),
            drained: false,
            next_pass: now,
            deferred_at: None,
        }
    }

    fn until_pass(&self, now: Instant, wall_now: i64) -> Duration {
        let remaining = self.next_pass.saturating_duration_since(now);
        self.deferred_at.map_or(remaining, |at| {
            remaining.min(Duration::from_millis(
                at.saturating_sub(wall_now).max(0) as u64
            ))
        })
    }

    pub(super) async fn drain_if_due(
        &mut self,
        store: &Arc<AlfonsoCoreStore>,
        account: &AccountNames,
        publish: &impl publisher::Publish,
        clock: impl Fn() -> (Instant, i64),
    ) -> Result<bool, String> {
        let (now, wall_now) = clock();
        if self.until_pass(now, wall_now).is_zero() {
            self.enqueues.take();
        } else if !self.drained || self.enqueues.take().is_none() {
            return Ok(false);
        }

        // Bound each batch so a busy outbox cannot postpone credential renewal.
        let (mut drained, mut deferred_at, mut result) = (false, None, Ok(true));
        for _ in 0..100 {
            let (_, checked_at) = clock();
            match publisher::drain_one_with_retries(
                store.clone(),
                account,
                publish,
                checked_at,
                &mut self.retries,
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => {
                    drained = true;
                    // Use the time of the empty read, not completion: a retry
                    // that became due while the read was in flight must still wake us.
                    deferred_at = self.retries.next_deferred_after(checked_at);
                    break;
                }
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
        self.drained = drained;
        self.deferred_at = deferred_at;
        self.next_pass = clock().0
            + if drained {
                IDLE_BACKSTOP
            } else {
                SERVICE_INTERVAL
            };
        result
    }

    pub(super) async fn wait_for_service_or_outbox(&self) {
        // Even when the outbox is quiet, the connection loop still checks
        // consumers, connection health and credential deadlines on its usual tick.
        let delay = SERVICE_INTERVAL.min(self.until_pass(Instant::now(), now_ms()));
        tokio::select! {
            _ = tokio::time::sleep(delay) => {},
            _ = self.wake.notified(), if self.drained => {},
        }
    }
}

#[cfg(test)]
mod tests;
