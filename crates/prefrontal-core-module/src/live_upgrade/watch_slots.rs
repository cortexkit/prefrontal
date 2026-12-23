use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use subc_client_rs::RouteHandle;
use tokio::sync::watch;

use super::MAX_OPEN_WATCHES;

/// Capacity and shutdown signals for watches on the current connection.
#[derive(Default)]
pub(crate) struct WatchRegistry {
    state: Mutex<RegistryState>,
    /// Serialize served reads with watch evaluations and order their observations.
    snapshot_clock: tokio::sync::Mutex<u64>,
}

#[derive(Default)]
struct RegistryState {
    connection: u64,
    next_id: u64,
    open: HashMap<u64, OpenWatch>,
    stopping: bool,
}

struct OpenWatch {
    route: RouteHandle,
    end: watch::Sender<bool>,
}

#[derive(Debug)]
pub(crate) enum OpenRefusal {
    Capacity,
    Stopping,
}

impl WatchRegistry {
    pub(crate) async fn snapshot_clock(&self) -> tokio::sync::MutexGuard<'_, u64> {
        self.snapshot_clock.lock().await
    }

    fn lock(&self) -> MutexGuard<'_, RegistryState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn open(
        self: &Arc<Self>,
        connection: u64,
        route: RouteHandle,
    ) -> Result<WatchSlot, OpenRefusal> {
        let mut state = self.lock();
        if state.stopping || state.connection != connection {
            return Err(OpenRefusal::Stopping);
        }
        if state.open.len() >= MAX_OPEN_WATCHES {
            return Err(OpenRefusal::Capacity);
        }
        let id = state.next_id;
        state.next_id += 1;
        let (end, ended) = watch::channel(false);
        state.open.insert(id, OpenWatch { route, end });
        Ok(WatchSlot {
            registry: Arc::clone(self),
            id,
            ended,
        })
    }

    pub(crate) fn end_route(&self, connection: u64, route: &RouteHandle) {
        let state = self.lock();
        if state.connection == connection {
            for watch in state.open.values().filter(|watch| watch.route == *route) {
                watch.end.send_replace(true);
            }
        }
    }

    pub(crate) fn retire(&self, retiring: u64, replacement: u64) {
        let mut state = self.lock();
        if state.connection == retiring {
            state.connection = replacement;
            for (_, watch) in state.open.drain() {
                watch.end.send_replace(true);
            }
        }
    }

    /// End every open watch with StreamEnd and refuse new ones: core is stopping.
    pub(crate) fn end_all(&self) {
        let mut state = self.lock();
        state.stopping = true;
        for watch in state.open.values() {
            watch.end.send_replace(true);
        }
    }

    #[cfg(test)]
    pub(crate) fn open_count(&self) -> usize {
        self.lock().open.len()
    }
}

/// Dropping a watch frees its slot, whatever ended it.
pub(crate) struct WatchSlot {
    registry: Arc<WatchRegistry>,
    id: u64,
    pub(crate) ended: watch::Receiver<bool>,
}

impl Drop for WatchSlot {
    fn drop(&mut self) {
        self.registry.lock().open.remove(&self.id);
    }
}
