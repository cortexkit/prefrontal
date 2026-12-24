//! One daemon connection per head scope and runner, shared by the calls core
//! makes to that runner for the head.
//!
//! Opening a connection authenticates with the daemon, so a connection per
//! call made every delivery to a runner-hosted head connect, open its route
//! and describe the runner again. The cached connection keeps the subc
//! client's route cache warm, and the runner's last `role.describe` answer is
//! kept beside it.

use prefrontal_core::held_memory::{HeldBytes, TryHold, LOCK_WAIT};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// How long a cached connection may sit unused before it is closed.
pub const RUNNER_HEAD_PORT_IDLE: Duration = Duration::from_secs(10 * 60);

/// How long a cached `role.describe` answer is used before the runner is asked
/// again. A runner's capability groups change only when it restarts, and a
/// restart usually fails the next call on the cached connection, which drops
/// the entry. This bound covers a restart that left the connection usable.
pub const RUNNER_HEAD_DESCRIBE_TTL: Duration = Duration::from_secs(60);

/// What a cached connection belongs to. A head has one live scope at a time,
/// so a new scope ref or epoch for the same head and runner retires the old
/// entry.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RunnerHeadPortKey {
    pub agent_id: String,
    pub scope_ref: String,
    pub scope_epoch: u64,
    pub module: String,
}
prefrontal_core::held_bytes!(RunnerHeadPortKey {
    agent_id,
    scope_ref,
    module
});

/// A cached daemon connection with the runner's last describe answer.
pub struct RunnerHeadConnection<C> {
    pub consumer: Arc<C>,
    describe: Mutex<Option<(Value, Instant)>>,
    last_used: Mutex<Instant>,
}

impl<C> RunnerHeadConnection<C> {
    fn new(consumer: C) -> Self {
        Self {
            consumer: Arc::new(consumer),
            describe: Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
        }
    }

    /// The runner's describe answer, if one was read within
    /// [`RUNNER_HEAD_DESCRIBE_TTL`].
    pub fn cached_describe(&self) -> Option<Value> {
        self.describe
            .lock()
            .expect("runner head describe poisoned")
            .as_ref()
            .filter(|(_, at)| at.elapsed() < RUNNER_HEAD_DESCRIBE_TTL)
            .map(|(describe, _)| describe.clone())
    }

    pub fn remember_describe(&self, describe: &Value) {
        *self.describe.lock().expect("runner head describe poisoned") =
            Some((describe.clone(), Instant::now()));
    }

    /// Drop the cached describe answer, so the next describe asks the runner.
    pub fn forget_describe(&self) {
        *self.describe.lock().expect("runner head describe poisoned") = None;
    }

    fn idle(&self) -> bool {
        self.last_used
            .lock()
            .expect("runner head connection poisoned")
            .elapsed()
            >= RUNNER_HEAD_PORT_IDLE
    }

    fn touch(&self) {
        *self
            .last_used
            .lock()
            .expect("runner head connection poisoned") = Instant::now();
    }
}

type Slot<C> = Arc<tokio::sync::Mutex<Option<Arc<RunnerHeadConnection<C>>>>>;

/// The cached connections, one slot per [`RunnerHeadPortKey`]. A slot's lock is
/// held only while its connection is opened, so two calls for one head never
/// open two connections, and calls for other heads never wait.
pub struct RunnerHeadPortCache<C> {
    slots: Mutex<HashMap<RunnerHeadPortKey, Slot<C>>>,
}

impl<C> RunnerHeadPortCache<C> {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.nested(
            "runner_head.connections",
            &self.slots,
            |slots, meter| {
                let keys = slots.keys().map(|key| key.held_bytes(meter)).sum();
                (keys, slots.values().cloned().collect::<Vec<_>>())
            },
            |slot, meter| {
                let connection = slot.try_hold(LOCK_WAIT, Clone::clone).flatten();
                connection.map_or(0, |connection| {
                    connection
                        .describe
                        .try_hold(LOCK_WAIT, |describe| describe.held_bytes(meter))
                        .unwrap_or(0)
                })
            },
        );
    }
}

impl<C> Default for RunnerHeadPortCache<C> {
    fn default() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }
}

impl<C> RunnerHeadPortCache<C> {
    /// The connection for `key`, opened with `connect` when there is none.
    pub async fn connection<E, F, Fut>(
        &self,
        key: &RunnerHeadPortKey,
        connect: F,
    ) -> Result<Arc<RunnerHeadConnection<C>>, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<C, E>>,
    {
        let slot = {
            let mut slots = self.slots.lock().expect("runner head port cache poisoned");
            slots.retain(|other, slot| {
                if other == key {
                    return true;
                }
                // The head's earlier scope is never used again.
                if other.agent_id == key.agent_id && other.module == key.module {
                    return false;
                }
                // A slot being opened is kept; an empty or idle one is closed.
                slot.try_lock()
                    .map(|cell| cell.as_ref().is_some_and(|connection| !connection.idle()))
                    .unwrap_or(true)
            });
            Arc::clone(slots.entry(key.clone()).or_default())
        };
        let mut cell = slot.lock().await;
        if let Some(connection) = cell.as_ref() {
            connection.touch();
            return Ok(Arc::clone(connection));
        }
        let connection = Arc::new(RunnerHeadConnection::new(connect().await?));
        *cell = Some(Arc::clone(&connection));
        Ok(connection)
    }

    /// Stop handing out `connection` for `key`, after a call on it failed in
    /// transport. The next call opens a fresh connection. Calls already
    /// holding it keep it until they finish.
    pub fn forget(&self, key: &RunnerHeadPortKey, connection: &Arc<RunnerHeadConnection<C>>) {
        let Some(slot) = self
            .slots
            .lock()
            .expect("runner head port cache poisoned")
            .get(key)
            .cloned()
        else {
            return;
        };
        // A locked slot is opening a new connection, so it can't hold this one.
        if let Ok(mut cell) = slot.try_lock() {
            if cell
                .as_ref()
                .is_some_and(|cached| Arc::ptr_eq(cached, connection))
            {
                *cell = None;
            }
        };
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.slots.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn key(agent: &str, epoch: u64) -> RunnerHeadPortKey {
        RunnerHeadPortKey {
            agent_id: agent.into(),
            scope_ref: format!("scope-{agent}"),
            scope_epoch: epoch,
            module: "broca".into(),
        }
    }

    async fn open(
        cache: &RunnerHeadPortCache<usize>,
        key: &RunnerHeadPortKey,
        connects: &AtomicUsize,
    ) -> Arc<RunnerHeadConnection<usize>> {
        cache
            .connection(key, || async {
                Ok::<_, ()>(connects.fetch_add(1, Ordering::SeqCst))
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn calls_for_one_head_share_a_connection_until_a_transport_failure() {
        let cache = RunnerHeadPortCache::default();
        let connects = AtomicUsize::new(0);
        let first = open(&cache, &key("head", 1), &connects).await;
        let second = open(&cache, &key("head", 1), &connects).await;
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            connects.load(Ordering::SeqCst),
            1,
            "a second call must not connect"
        );
        // Another head gets its own connection, and keeps the first one's.
        let other = open(&cache, &key("other", 1), &connects).await;
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!(cache.len(), 2);
        cache.forget(&key("head", 1), &first);
        let reopened = open(&cache, &key("head", 1), &connects).await;
        assert!(!Arc::ptr_eq(&first, &reopened));
        assert_eq!(connects.load(Ordering::SeqCst), 3);
        // Forgetting a connection the slot no longer holds changes nothing.
        cache.forget(&key("head", 1), &first);
        assert!(Arc::ptr_eq(
            &reopened,
            &open(&cache, &key("head", 1), &connects).await
        ));
    }

    #[tokio::test]
    async fn a_new_scope_epoch_retires_the_heads_old_connection() {
        let cache = RunnerHeadPortCache::default();
        let connects = AtomicUsize::new(0);
        let old = open(&cache, &key("head", 1), &connects).await;
        let new = open(&cache, &key("head", 2), &connects).await;
        assert!(!Arc::ptr_eq(&old, &new));
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn describe_answers_and_idle_connections_expire() {
        let cache = RunnerHeadPortCache::default();
        let connects = AtomicUsize::new(0);
        let connection = open(&cache, &key("head", 1), &connects).await;
        assert_eq!(connection.cached_describe(), None);
        connection.remember_describe(&json!({"capabilities":["plans"]}));
        assert_eq!(
            connection.cached_describe(),
            Some(json!({"capabilities":["plans"]}))
        );
        tokio::time::advance(RUNNER_HEAD_DESCRIBE_TTL).await;
        assert_eq!(connection.cached_describe(), None);
        tokio::time::advance(RUNNER_HEAD_PORT_IDLE).await;
        // Opening another head's connection closes the idle one.
        open(&cache, &key("other", 1), &connects).await;
        assert_eq!(cache.len(), 1);
        open(&cache, &key("head", 1), &connects).await;
        assert_eq!(connects.load(Ordering::SeqCst), 3);
    }
}
