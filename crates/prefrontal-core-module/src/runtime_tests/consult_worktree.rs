//! Runtime-bound tests for Athena consults and worktree maintenance. See the parent
//! module for why they live here.

pub(crate) mod consult;
mod consult_owner;
// Preserve the tests' existing formatting.
#[rustfmt::skip]
mod consult_pinned_follow_up;
mod consult_prepared_selection_readiness;
mod prepared_send_block;
mod seat_module_hooks;
pub(crate) mod worktree_runtime;

pub(crate) use consult::{
    consult_manager_athena_v2_driver_tests_items, consult_manager_runtime_behavior_tests_items,
};
