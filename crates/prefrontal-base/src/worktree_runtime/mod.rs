//! Worktree lifecycle and activity tracking.

pub use crate::worktree::{activity, cache_diagnostics};
#[doc(hidden)]
pub mod cache_scan;
mod cache_task;
#[doc(hidden)]
pub mod cache_timer;
#[doc(hidden)]
pub mod checkout_owners;
#[doc(hidden)]
pub use cache_task::terminal_cache_task;
mod hydration_enrichment;
mod interruption;
pub mod janitor;
#[doc(hidden)]
pub mod pool_audit;
pub mod pool_ranking;
pub mod pool_refill;
mod readiness;
pub mod reclaim_proof;
pub mod reclaim_retry;
mod reclaimed_refs;
#[doc(hidden)]
pub mod recreated_checkout;
mod runtime;
pub mod timing;

pub use hydration_enrichment::{
    unrecorded_frozen_inputs, HydrationEnrichment, HydrationEnrichmentRun,
};
pub use interruption::{interrupted_attempt_carried, record_interrupted_retry_preservation};
#[doc(hidden)]
pub use readiness::checkout_removed_detail;
pub use readiness::{worktree_readiness_error, WorktreeReadinessMode, CHECKOUT_REMOVED};
#[cfg(any(test, feature = "test-support"))]
pub use runtime::{notify_worktree_op_release_for_test, worktree_op_release_signal_for_test};
pub use runtime::{worktree_runtime_items, worktree_runtime_methods};
mod reclaim_test_seam;
pub use reclaim_test_seam::worktree_reclaim_test_seam_items;
mod removal_test_seam;
pub use removal_test_seam::worktree_removal_test_seam_items;

pub mod service_items;
