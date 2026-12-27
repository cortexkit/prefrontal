use std::collections::HashMap;

use crate::checkouts::preserve::WorktreePreservationFailureRow;

/// The store-derived slice of the health report (everything domain_health would otherwise read
/// from SQLite). `computed_at == 0` means "no pass has run yet" (boot): report Ok with a note
/// rather than blocking boot health on a store read.
#[derive(Debug, Clone, Default)]
pub struct HealthStoreSnapshot {
    pub writes_top: String,
    pub waiting_on_run: i64,
    pub computed_at: i64,
    // Total counters are retained for compatibility with existing status readers.
    pub sent_pending: i64,
    pub outcome_unknown: i64,
    pub sent_pending_critical: i64,
    pub outcome_unknown_critical: i64,
    pub sent_pending_cosmetic: i64,
    pub outcome_unknown_cosmetic: i64,
    /// The unsettled critical intents behind the counters, with each intent's mint time: the
    /// health surface renders per-intent id + age from these (age is always computed against
    /// `created_at`, never against the snapshot time).
    pub critical_unsettled: Vec<prefrontal_core::effects::store::UnsettledCriticalIntentRow>,
    /// Wakes held because their owner died and no live host serves their directory. Excluded
    /// from `critical_unsettled`: they are waiting on a host to exist, not a delivery backlog.
    pub owner_held: Vec<prefrontal_core_store::OwnerHeldIntent>,
    /// Pi deliveries the plugin has reported as held in Pi's own queue behind a
    /// running turn. A fresh report within `HOST_QUEUED_MAX_WAIT_MS` waits for
    /// that turn, not a delivery fault, unless the recipient is now known idle.
    pub host_queued: Vec<prefrontal_core_store::HostQueuedIntent>,
    /// Intents settled within the last 10 minutes: the throughput sibling that pairs with the
    /// unsettled gauges (a gauge designed to read zero needs a neighbour that does not, else
    /// "0 critical" and "counter never wired" render identically).
    pub settled_recent: i64,
    pub completing: usize,
    pub active_rooms: i64,
    pub quarantined_rooms_24h: i64,
    pub quarantined_pool_slots: usize,
    pub quarantined_pending_guard_pool_slots: usize,
    // The phase-entry timestamp is the durable blocked-since anchor for unsettled teardown.
    pub memory_store_divergence_total: u64,
    pub memory_store_divergence_active: u64,
    pub memory_store_divergence_latest: Option<String>,
    // The task that stayed diverged across consecutive passes, which is what
    // degrades health; `latest` may be a one-pass transient.
    pub memory_store_divergence_persistent: Option<String>,
    pub worktree_preservation_failures: Vec<WorktreePreservationFailureRow>,
    // Owner-controlled scratch refusals are notifications, never degraded-health failures.
    pub worktree_retention_notices: HashMap<String, String>,
    pub worktree_skipped_untracked_notices: HashMap<String, String>,
    // Terminal preservation failures to tell the owning head about once: the checkout
    // is kept without further retries, so these never degrade health either.
    pub worktree_exhausted_notices: HashMap<String, String>,
    pub store_error: Option<String>,
    /// Set while another computer has replaced this one, so nothing starts here.
    pub replaced: Option<String>,
}
