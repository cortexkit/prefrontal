//! Worker checkout services: in-process operation slots and checkout lifecycle.

use crate::health_snapshot::HealthStoreSnapshot;
use crate::projects_consumer::SharedProjectsConsumer;
use crate::worktree::WorktreesConfig;
use crate::worktree_runtime::cache_timer::TerminalCacheState;
use crate::worktree_runtime::HydrationEnrichment;
use pool::PoolState;
use prefrontal_core_store::AlfonsoCoreStore;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub mod caches;
pub mod host;
pub mod log;
pub mod make;
pub mod pool;
pub mod preserve;
pub mod ready;
pub mod reclaim;
pub mod remove;
pub mod slots;

pub use slots::CheckoutSlots;

pub struct CheckoutSettings {
    pub worktrees: Arc<Mutex<WorktreesConfig>>,
    pub project_root: PathBuf,
}

pub struct Checkouts {
    store: Arc<AlfonsoCoreStore>,
    settings: CheckoutSettings,
    projects: SharedProjectsConsumer,
    slots: CheckoutSlots,
    pool: PoolState,
    terminal_cache_state: TerminalCacheState,
    /// Store-derived health counters, precomputed on the recovery cadence. `health.check` reads
    /// this snapshot instead of queuing behind the store and risking the supervisor's probe deadline.
    health: Arc<Mutex<HealthStoreSnapshot>>,
    enrichment: Option<Arc<dyn HydrationEnrichment>>,
}

impl Checkouts {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        settings: CheckoutSettings,
        projects: SharedProjectsConsumer,
        health: Arc<Mutex<HealthStoreSnapshot>>,
        enrichment: Option<Arc<dyn HydrationEnrichment>>,
    ) -> Self {
        Self {
            store,
            settings,
            projects,
            slots: CheckoutSlots::default(),
            pool: PoolState::default(),
            terminal_cache_state: TerminalCacheState::default(),
            health,
            enrichment,
        }
    }

    pub fn slots(&self) -> &CheckoutSlots {
        &self.slots
    }

    pub fn health(&self) -> &Arc<Mutex<HealthStoreSnapshot>> {
        &self.health
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn terminal_cache_state(&self) -> &TerminalCacheState {
        &self.terminal_cache_state
    }
}
