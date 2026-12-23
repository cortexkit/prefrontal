use std::collections::HashSet;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use tokio::sync::futures::Notified;
use tokio::sync::Notify;

use super::store::{ConsultStore, ConsultStoreResult};
use super::types::{ConsultRecord, LlmAttemptRecord};

#[derive(Default)]
struct ConsultInflightState {
    active: Mutex<HashSet<String>>,
    released: Notify,
}

#[derive(Clone, Default)]
pub struct ConsultInflight {
    inner: Arc<ConsultInflightState>,
}

impl ConsultInflight {
    pub fn claim(&self, consult_id: &str) -> Option<ConsultInflightGuard> {
        let mut active = self.inner.active.lock().unwrap_or_else(|e| e.into_inner());
        if !active.insert(consult_id.to_string()) {
            return None;
        }
        Some(ConsultInflightGuard {
            consult_id: consult_id.to_string(),
            inner: Arc::clone(&self.inner),
        })
    }

    pub fn contains(&self, consult_id: &str) -> bool {
        self.inner
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(consult_id)
    }

    /// A wait for the next release of any in-flight guard, without periodic
    /// timer wakeups. Every release wakes every waiter, since a release does not
    /// say which consult the waiter wants. The wait is registered when this is
    /// called, so call it before trying a claim: a release that lands between
    /// the failed claim and the `.await` still wakes it.
    pub fn release_notified(&self) -> Pin<Box<Notified<'_>>> {
        let mut notified = Box::pin(self.inner.released.notified());
        notified.as_mut().enable();
        notified
    }
}

pub struct ConsultInflightGuard {
    consult_id: String,
    inner: Arc<ConsultInflightState>,
}

impl Drop for ConsultInflightGuard {
    fn drop(&mut self) {
        self.inner
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.consult_id);
        self.inner.released.notify_waiters();
    }
}

pub trait ConsultRecoveryDriver {
    fn drive_consult(&self, consult: &ConsultRecord) -> ConsultStoreResult<()>;
    fn drive_canceling_attempt(&self, attempt: &LlmAttemptRecord) -> ConsultStoreResult<()>;
}

/// Runs both recovery lanes from one cadence tick. Canceling attempts are paged
/// independently so terminal consults cannot hide still-live substrate work.
pub fn run_consult_recovery<S: ConsultStore, D: ConsultRecoveryDriver>(
    store: &S,
    driver: &D,
    inflight: &ConsultInflight,
    now: i64,
    page_size: usize,
) -> ConsultStoreResult<usize> {
    let page = store.list_recovery_page(now, page_size)?;
    let mut driven = 0;
    for consult in page.consults {
        let Some(_guard) = inflight.claim(&consult.consult_id) else {
            continue;
        };
        driver.drive_consult(&consult)?;
        driven += 1;
    }
    for attempt in page.canceling_attempts {
        let Some(_guard) = inflight.claim(&attempt.consult_id) else {
            continue;
        };
        driver.drive_canceling_attempt(&attempt)?;
        driven += 1;
    }
    Ok(driven)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_is_singleflight_and_releases_on_drop() {
        let inflight = ConsultInflight::default();
        let guard = inflight.claim("ct-1").unwrap();
        assert!(inflight.claim("ct-1").is_none());
        drop(guard);
        assert!(inflight.claim("ct-1").is_some());
    }

    #[tokio::test]
    async fn release_notifies_waiter() {
        let inflight = ConsultInflight::default();
        let guard = inflight.claim("ct-1").unwrap();
        let released = inflight.release_notified();
        drop(guard);
        released.await;
    }

    /// A release wakes every waiter, not only the oldest: the waiter for the
    /// consult that was released may be any of them.
    #[tokio::test]
    async fn release_wakes_every_waiter() {
        let inflight = ConsultInflight::default();
        let guard = inflight.claim("ct-1").unwrap();
        let first = inflight.release_notified();
        let second = inflight.release_notified();
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            first.await;
            second.await;
        })
        .await
        .expect("one release wakes both waiters");
    }
}
