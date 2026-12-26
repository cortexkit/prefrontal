//! Runtime-bound tests for Athena consults and worktree maintenance.

pub(crate) mod consult;
mod consult_owner;
// Preserve the tests' existing formatting.
#[rustfmt::skip]
mod consult_pinned_follow_up;
mod consult_prepared_selection_readiness;
mod prepared_send_block;
mod seat_module_hooks;
mod seat_pictures;
pub(crate) mod worktree_runtime;
