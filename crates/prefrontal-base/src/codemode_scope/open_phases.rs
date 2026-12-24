//! Where the time of one `codemode.run_scope.open` goes, logged when it was
//! slow. Every program waits for this operation before its first line runs.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use crate::head_tools::CatalogReads;

const SLOW: Duration = Duration::from_millis(100);

pub(super) struct OpenPhases {
    started: Instant,
    /// Reading the providers' catalogs and choosing the program's tools.
    pub(super) catalog: Duration,
    /// The two writes of the run's row.
    pub(super) store: Duration,
    /// Waiting for a turn to publish scopes, and the daemon's `scope.apply`.
    pub(super) apply: Duration,
    /// Opening the head's own routes to the program's providers.
    pub(super) parent_routes: Duration,
    pub(super) reads: CatalogReads,
}

impl OpenPhases {
    pub(super) fn start() -> Self {
        Self {
            started: Instant::now(),
            catalog: Duration::ZERO,
            store: Duration::ZERO,
            apply: Duration::ZERO,
            parent_routes: Duration::ZERO,
            reads: CatalogReads::default(),
        }
    }

    /// One line for an open that took longer than [`SLOW`], none otherwise.
    /// The total also covers what no phase names, such as waiting for the
    /// invoking scope to reach the daemon.
    pub(super) fn log_if_slow(&self, run_id: &str, opened: bool) {
        let total = self.started.elapsed();
        if total <= SLOW {
            return;
        }
        let ms = |phase: Duration| phase.as_millis() as u64;
        tracing::info!(
            run_id,
            opened,
            total_ms = ms(total),
            catalog_ms = ms(self.catalog),
            store_ms = ms(self.store),
            apply_ms = ms(self.apply),
            parent_routes_ms = ms(self.parent_routes),
            catalogs = self.reads.total,
            catalogs_cached = self.reads.cached,
            "codemode_run_scope_open_slow"
        );
    }
}

/// Run `work` and add its time to `phase`.
pub(super) async fn timed<T>(phase: &mut Duration, work: impl Future<Output = T>) -> T {
    let started = Instant::now();
    let result = work.await;
    *phase += started.elapsed();
    result
}
