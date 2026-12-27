use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::{timeout, Instant};

use super::{CatalogConsumer, CatalogRefusal, PackageKind};
use crate::{
    catalog_blob::{valid_digest, CatalogWire},
    knowhow::online_catalog::{Availability, AvailablePackage, Packages},
};

pub(super) const OP: &str = "catalog.available";
const MAX_AGE: Duration = Duration::from_secs(60);
const RETRY_AFTER: Duration = Duration::from_secs(60);
const BUDGET: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct AvailableCache {
    read: tokio::sync::Mutex<()>,
    last: Mutex<LastRead>,
}

#[derive(Default)]
struct LastRead {
    snapshot: Option<(Instant, Arc<Packages>)>,
    unsupported_epoch: Option<u64>,
    failure: Option<(u64, Instant)>,
}

impl LastRead {
    fn current(&self, epoch: u64, allow_stale: bool) -> Option<Availability> {
        if self.unsupported_epoch == Some(epoch) {
            return Some(Availability::Unsupported);
        }
        let cooling_down = self
            .failure
            .is_some_and(|(failed_epoch, at)| failed_epoch == epoch && at.elapsed() < RETRY_AFTER);
        self.snapshot
            .as_ref()
            .and_then(|(read, packages)| {
                (allow_stale || cooling_down || read.elapsed() < MAX_AGE)
                    .then(|| Availability::Ready(Arc::clone(packages)))
            })
            .or_else(|| cooling_down.then_some(Availability::Unavailable))
    }
}

impl CatalogConsumer {
    /// Fetch never starts a Catalog read, even when the last snapshot is old.
    pub fn available_snapshot(&self) -> Option<Arc<Packages>> {
        match self
            .available
            .last
            .lock()
            .unwrap()
            .current(self.wire.connection_epoch(), true)
        {
            Some(Availability::Ready(packages)) => Some(packages),
            _ => None,
        }
    }

    pub async fn read_available(&self) -> Availability {
        let current = |allow_stale| {
            self.available
                .last
                .lock()
                .unwrap()
                .current(self.wire.connection_epoch(), allow_stale)
        };
        if let Some(snapshot) = current(false) {
            return snapshot;
        }
        let Ok(_reading) = self.available.read.try_lock() else {
            let _reading = timeout(BUDGET, self.available.read.lock()).await;
            return current(true).unwrap_or(Availability::Unavailable);
        };
        if let Some(snapshot) = current(false) {
            return snapshot;
        }
        // Record the outcome before releasing the lock, including a timed-out
        // read. Waiting callers must not start another refresh after a timeout.
        let result = timeout(BUDGET, read_pages(self.wire.as_ref())).await;
        let epoch = self.wire.connection_epoch();
        let mut last = self.available.last.lock().unwrap();
        match result {
            Ok(Ok(Some(packages))) => {
                let packages = Arc::new(packages);
                last.snapshot = Some((Instant::now(), Arc::clone(&packages)));
                last.unsupported_epoch = None;
                last.failure = None;
                Availability::Ready(packages)
            }
            Ok(Ok(None)) => {
                last.snapshot = None;
                last.failure = None;
                Availability::Unavailable
            }
            Ok(Err(error)) if unknown_operation(&error.code) => {
                last.unsupported_epoch = Some(epoch);
                last.failure = None;
                Availability::Unsupported
            }
            Ok(Err(_)) | Err(_) => {
                last.failure = Some((epoch, Instant::now()));
                last.current(epoch, true)
                    .unwrap_or(Availability::Unavailable)
            }
        }
    }
}

pub(super) fn unknown_operation(code: &str) -> bool {
    matches!(
        code,
        "unknown_method" | "unknown_operation" | "method_not_found"
    )
}

#[derive(Deserialize)]
struct Page {
    ready: bool,
    revision: Option<String>,
    packages: Vec<Value>,
    next: Option<String>,
}

#[derive(Deserialize)]
struct Row {
    name: String,
    #[serde(rename = "version")]
    _version: String,
    kind: PackageKind,
    title: Option<String>,
    summary: String,
    publisher: Option<Value>,
    #[serde(rename = "first_party")]
    _first_party: bool,
    installed: bool,
}

async fn read_pages(wire: &dyn CatalogWire) -> Result<Option<Packages>, CatalogRefusal> {
    let malformed = || CatalogRefusal::named("catalog_decode", Value::Null);
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Reply {
        Page { result: Page },
        Refused { error: CatalogRefusal },
    }

    // Never mix pages across revisions. Another change after two restarts
    // leaves the last complete snapshot in place.
    'restart: for _ in 0..=2 {
        let mut packages = Packages::new();
        let mut after: Option<String> = None;
        let mut revision = None;
        loop {
            let mut params = json!({"kinds": ["skill", "flow"], "limit": 200});
            if let Some(after) = &after {
                params["after"] = json!(after);
            }
            let bytes = wire.call(OP, params).await?;
            let page = match serde_json::from_slice(&bytes).map_err(|_| malformed())? {
                Reply::Page { result } => result,
                Reply::Refused { error } => return Err(error),
            };
            if !page.ready {
                return Ok(None);
            }
            let seen = page
                .revision
                .filter(|revision| valid_digest(revision))
                .ok_or_else(malformed)?;
            if let Some(revision) = &revision {
                if *revision != seen {
                    continue 'restart;
                }
            } else {
                revision = Some(seen);
            }
            for row in page
                .packages
                .into_iter()
                .filter_map(|row| serde_json::from_value::<Row>(row).ok())
            {
                if row.installed || !matches!(row.kind, PackageKind::Skill | PackageKind::Flow) {
                    continue;
                }
                let publisher = row
                    .publisher
                    .as_ref()
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                packages.insert(
                    row.name,
                    AvailablePackage {
                        kind: row.kind,
                        title: row.title,
                        summary: row.summary,
                        publisher,
                    },
                );
            }
            let Some(next) = page.next else {
                return Ok(Some(packages));
            };
            if next.is_empty() || after.as_ref().is_some_and(|after| &next <= after) {
                return Err(malformed());
            }
            after = Some(next);
        }
    }
    Err(CatalogRefusal::named(
        "catalog_listing_changed",
        Value::Null,
    ))
}

#[cfg(test)]
mod tests;
