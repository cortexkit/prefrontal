//! Single-binary harness for the prefrontal-core-module end-to-end suite.
//!
//! Nextest applies the `core-module-e2e` serial group from `.config/nextest.toml`:
//! `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all`
//!
//! The libtest runner must be serialized explicitly:
//! `cargo test -p prefrontal-core-module --features fault-seams,test-support --test e2e -- --include-ignored --test-threads 1`

#[path = "e2e/common/mod.rs"]
mod common;

#[path = "e2e/agent_identity_cutover.rs"]
mod agent_identity_cutover;
#[path = "e2e/agent_registry_e2e.rs"]
mod agent_registry_e2e;
#[path = "e2e/broca_fetch_plan_e2e.rs"]
mod broca_fetch_plan_e2e;
#[path = "e2e/core_log_e2e.rs"]
mod core_log_e2e;
// The shutdown rig uses POSIX kill and checks that children can outlive core.
#[cfg(unix)]
#[path = "e2e/core_shutdown_e2e.rs"]
mod core_shutdown_e2e;
#[path = "e2e/daemon_env_fence_e2e.rs"]
mod daemon_env_fence_e2e;
#[path = "e2e/flow_packages.rs"]
mod flow_packages;
#[path = "e2e/manager_cadence_loops_e2e.rs"]
mod manager_cadence_loops_e2e;
#[path = "e2e/manager_circuit_breaker_e2e.rs"]
mod manager_circuit_breaker_e2e;
#[path = "e2e/manager_consult_e2e.rs"]
mod manager_consult_e2e;
#[path = "e2e/manager_launch_budget_e2e.rs"]
mod manager_launch_budget_e2e;
#[path = "e2e/manager_llm_runner_acceptance_e2e.rs"]
mod manager_llm_runner_acceptance_e2e;
#[path = "e2e/manager_llm_runner_substrate_e2e.rs"]
mod manager_llm_runner_substrate_e2e;
#[path = "e2e/manager_partition_e2e.rs"]
mod manager_partition_e2e;
#[path = "e2e/manager_restart_e2e.rs"]
mod manager_restart_e2e;
#[path = "e2e/manager_worktree_e2e.rs"]
mod manager_worktree_e2e;
#[path = "e2e/persona_lifecycle_e2e.rs"]
mod persona_lifecycle_e2e;
#[path = "e2e/push_callosum_e2e.rs"]
mod push_callosum_e2e;
#[path = "e2e/quick_sessions_e2e.rs"]
mod quick_sessions_e2e;
#[path = "e2e/real_daemon_e2e.rs"]
mod real_daemon_e2e;
#[path = "e2e/room_cadence_replay_e2e.rs"]
mod room_cadence_replay_e2e;
#[path = "e2e/routing_project_stamp.rs"]
mod routing_project_stamp;
#[path = "e2e/routing_v1_link_e2e.rs"]
mod routing_v1_link_e2e;
#[path = "e2e/runner_head_attach_e2e.rs"]
mod runner_head_attach_e2e;
#[path = "e2e/scope_owner_e2e.rs"]
mod scope_owner_e2e;
#[path = "e2e/spec_status_e2e.rs"]
mod spec_status_e2e;
#[path = "e2e/tool_provider_catalog_e2e.rs"]
mod tool_provider_catalog_e2e;
#[path = "e2e/wake_delivery_e2e.rs"]
mod wake_delivery_e2e;
