use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use prefrontal_core_store::AlfonsoCoreStore;

use crate::catalog_follower::CatalogSlot;

/// The observable state `manager.status` exposes (the anti-false-green assertion:
/// "didn't hang" is not proof; these fields prove the round-trip actually landed).
#[derive(Debug, Clone, Default)]
pub struct ManagerObservable {
    /// Monotonic count of events the plugin has forwarded (proves event-forward).
    pub last_event_seq: i64,
    /// The most recent forwarded event's type (diagnostic).
    pub last_event_type: Option<String>,
    /// Epoch-ms of the last completed slow-sweep (liveness; if this stalls, the
    /// silent-crash net is down).
    pub last_poll_at: Option<i64>,
    /// Count of in-flight gate evals (vs the semaphore cap: saturation observable).
    pub gate_evals_in_flight: u32,
}

/// Shared dependencies for core's feature services, so they don't need the whole
/// runtime. Add a field here only when a service needs it.
#[derive(Clone)]
pub struct CoreContext {
    pub store: Arc<AlfonsoCoreStore>,
    pub connection_file: PathBuf,
    pub catalog_consumer: CatalogSlot,
    /// The operator config files core reads itself: the global file and each
    /// served project's file, re-read when they change on disk.
    pub core_config: Arc<crate::core_config::AppliedSettings>,
    /// Soft routing consumer used for selection, cooldowns, and live model facts.
    pub route_cooldown_recorder: Arc<dyn crate::routing_cooldown::RouteCooldownRecorder>,
    /// Soft consumer for the ck-projects registry (resolve/register).
    /// Legacy metadata callers fail open when the project registry is down;
    /// audience sink admission requires a current answer and fails closed.
    /// Atomically swappable so request paths load it without a configuration lock.
    pub projects_consumer: crate::projects_consumer::SharedProjectsConsumer,
    pub activity: crate::activity_ledger::ActivityLedger,
    /// Attachments owns its per-upload serialization state. Callers reach
    /// storage behavior only through its named lookup, mutation, and
    /// maintenance seams.
    pub attachments: crate::attachments::Attachments,
    pub sqlite_path: PathBuf,
    pub project_root: PathBuf,
    pub observable: Arc<Mutex<ManagerObservable>>,
    /// Separately owned Broca transport. Other core code can register lifecycle consumers but
    /// cannot access a stream or the hub's transport state directly.
    pub subscription_hub: Arc<crate::subscription_hub::SubscriptionHub>,
    /// Process-local reading-cadence batches. Display text never enters manager state or storage.
    pub display_batcher: Arc<crate::harness_display::DisplayBatcher>,
    /// Last observed session status ("busy"/"idle") per session. Canonical events keep it fresh;
    /// the first transcript read after a boot lazily recovers a missing value from host status.
    /// Absent after that bounded probe means unknown, never idle.
    pub session_activity_states: Arc<Mutex<HashMap<String, (&'static str, i64)>>>,
    /// Busy/idle per session from turn events or host reads, with the time of the last
    /// transition, for the fleet view. Empty after a restart (unknown).
    pub session_activity: Arc<crate::session_activity::SessionActivityTracker>,
    /// Heads' `browser_use` routes to cerebellum, one per head session.
    pub head_tools: Arc<crate::head_tools::HeadTools>,
    /// Broca run lifecycle events from core's durable event consumer: short calls and the
    /// status sweep wait on these instead of polling Broca.
    pub broca_run_events: Arc<crate::bus::broca_run_events::BrocaRunEvents>,
    /// Resolved worktree config (root/hydrate/cleanup), interior-mutable so the plugin can push the
    /// user's daemon-managed `worktrees` block at boot.
    /// A mason-eligible launch clones it (no lock held across an await) and runs the session in a
    /// worktree under it; non-mason tasks ignore it.
    pub worktrees: Arc<Mutex<crate::worktree::WorktreesConfig>>,
}

impl CoreContext {
    /// Send the display records of asks that closed since the last pass.
    pub fn drain_ask_completions(&self) {
        crate::forwarding_provider::tool_display::drain_ask_completions(
            &self.store,
            &self.connection_file,
            &self.catalog_consumer,
        );
    }

    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        self.core_config.held_memory(report);
        self.projects_consumer.held_memory(report);
        self.subscription_hub.held_memory(report);
        self.display_batcher.held_memory(report);
        self.session_activity.held_memory(report);
        self.head_tools.held_memory(report);
        self.broca_run_events.held_memory(report);
        self.broca_run_events.views.held_memory(report);
        report.collection("session.activity_states", &self.session_activity_states);
    }
}
