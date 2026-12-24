//! Requests for the scope-sync loop to look at the scope set again.

use std::collections::BTreeMap;
use std::panic::Location;
use std::sync::{Mutex, OnceLock};
use tokio::sync::Notify;

#[derive(Default)]
pub struct ScopePokes {
    pub changes: Notify,
    by_source: Mutex<BTreeMap<(&'static str, u32), u64>>,
}

impl ScopePokes {
    pub fn poke(&self, source: &'static Location<'static>) {
        // Count requests even when Notify coalesces them into one permit.
        *self
            .by_source
            .lock()
            .expect("scope poke counts poisoned")
            .entry((source.file(), source.line()))
            .or_default() += 1;
        self.changes.notify_one();
    }

    pub fn counts(&self) -> BTreeMap<String, u64> {
        self.by_source
            .lock()
            .expect("scope poke counts poisoned")
            .iter()
            .map(|(&(file, line), &count)| (format!("{file}:{line}"), count))
            .collect()
    }
}

pub fn scope_pokes() -> &'static ScopePokes {
    static POKES: OnceLock<ScopePokes> = OnceLock::new();
    POKES.get_or_init(ScopePokes::default)
}

/// Process-lifetime poke counts by Rust call site, before pass coalescing.
pub fn scope_sync_pokes_by_source() -> BTreeMap<String, u64> {
    scope_pokes().counts()
}

/// Tell the sync loop the scope set may have changed (a launch, a settle,
/// cancel, reject or discard, a head registration). The store already holds
/// the change; this requests a pass before the next periodic tick.
#[track_caller]
pub fn scope_set_changed() {
    scope_pokes().poke(Location::caller());
}
