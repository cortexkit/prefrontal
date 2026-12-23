use std::{collections::BTreeSet, sync::Mutex};

use super::{
    catalog::{Changes, Snapshot},
    scope_parking, Arc, REMOTE_PROVIDERS_CHANGED,
};
use tokio::sync::{watch, Notify};

use crate::plan_refresh_requests::REQUESTS;

#[derive(Default)]
pub(super) struct Batch {
    pub(super) heads: BTreeSet<String>,
    pub(super) catalog: Option<Changes>,
    pub(super) remote: bool,
}

impl Batch {
    pub(super) fn is_empty(&self) -> bool {
        self.heads.is_empty() && self.catalog.is_none() && !self.remote
    }

    fn merge(&mut self, newer: Self) {
        self.heads.extend(newer.heads);
        self.remote |= newer.remote;
        if let Some(newer) = newer.catalog {
            if let Some(changes) = &mut self.catalog {
                changes.merge(newer);
            } else {
                self.catalog = Some(newer);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Dirty {
    batch: Mutex<Batch>,
    pub(super) ready: Notify,
}

impl Dirty {
    pub(super) fn record(&self, batch: Batch) {
        if !batch.is_empty() {
            self.batch.lock().unwrap().merge(batch);
            self.ready.notify_one();
        }
    }

    pub(super) fn take(&self) -> Batch {
        std::mem::take(&mut *self.batch.lock().unwrap())
    }
}

/// Keep collecting while a refresh holds a head lock or waits for a provider.
/// The driver takes one combined batch only after its current pass finishes.
pub(super) async fn collect(dirty: &Dirty, mut updates: watch::Receiver<Option<Arc<Snapshot>>>) {
    let mut previous: Option<Arc<Snapshot>> = None;
    loop {
        let batch = tokio::select! {
            _ = REMOTE_PROVIDERS_CHANGED.notified() => Batch { remote: true, ..Batch::default() },
            _ = scope_parking::SCOPE_RETURNED.notified() => Batch {
                heads: scope_parking::take_returned_heads(), ..Batch::default()
            },
            _ = REQUESTS.ready.notified() => Batch {
                heads: REQUESTS.take(), ..Batch::default()
            },
            update = updates.changed() => {
                if update.is_err() { return; }
                let catalog = updates.borrow_and_update().clone().and_then(|current| {
                    match previous.replace(Arc::clone(&current)) {
                        Some(old) => Changes::between(&old, &current),
                        None => Changes::initial(&current),
                    }
                });
                Batch { catalog, ..Batch::default() }
            },
        };
        dirty.record(batch);
    }
}
