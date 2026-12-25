//! What `crate::` means in the five test programs.
//!
//! The tests were written inside `prefrontal-core-module` and name things by their path there.
//! Each program therefore starts from the library's own module tree, re-exported here, and lays
//! the modules that hold its tests over it: a module of a program has the library's name for it,
//! re-exports the library's module and adds the tests. That also keeps every test's name.

// Each program uses its own part of this list.
#![allow(unused_imports)]

pub use prefrontal_core_module::*;

// The library keeps these names to itself, or has them only in its own tests.
#[cfg(unix)]
pub use prefrontal_base::private_state;
pub use prefrontal_base::{
    ask_reminder, background_owner, broca_0_7_samples, broca_account_continue_samples,
    broca_cache_write_split_samples, broca_contract_0748_fixtures, broca_generation_samples,
    broca_held_calls_status_samples, broca_media_samples, broca_model_fallback_samples,
    broca_open_transient_samples, broca_provider_fallback_samples, broca_queued_refusal_samples,
    broca_read_role_samples, broca_refusal_class_samples, broca_refusal_samples,
    broca_rich_ui_stamp_samples, broca_run_awaits_samples, broca_run_error_cause_samples,
    broca_run_provider_code_samples, broca_runaway_loop_samples, broca_send_ids_samples,
    broca_service_tier_samples, broca_session_change_fixtures, broca_subscribe_flatten_samples,
    broca_tool_outage_samples, broca_turn_system_samples, cache_policy, clock,
    diagnostics_unshipped, git_policy, internal_docs, log_capture, message_marks,
    not_delivered_step2_samples, routing_fixture_bodies, routing_report, routing_wait,
    runner_send_early_samples, runner_session_release, send_promote_v2_samples, sidekick_answers,
    subscription_hub, system_reminder, task_lifecycle, test_heap, test_paths, test_support,
    text_bounds, tracked_io, work_allow_paths, worker_liveness, worker_prompt, worktree_runtime,
};
pub use prefrontal_campaign::consult;

pub mod manager_runtime {
    pub use prefrontal_base::task_lifecycle::quota_wait_notice;
    pub use prefrontal_core_module::manager_runtime::*;

    pub mod tests {
        pub use prefrontal_core_module::test_runtime::aft_daemon::spawn_fake_aft_catalog_daemon;
        pub use prefrontal_core_module::test_runtime::projects::{
            runtime_with_projects_consumer, FakeProjectsConsumer,
        };
        pub use prefrontal_core_module::test_runtime::runtime::{
            hold_fixture_project_pools, hold_task_project_pool, runtime,
            runtime_with_cooldown_recorder, runtime_with_seated_panel,
        };
        pub use prefrontal_core_module::test_runtime::store_rows::usage_attempt;
        pub use prefrontal_core_module::test_runtime::worker_liveness::{
            completed_undeclared_task_fixture, record_worker_parent_wait_ask, seed_probe_worker,
            seed_unconditional_completion_sweep_task_created_at,
        };
    }
}
