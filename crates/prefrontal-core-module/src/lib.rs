#![recursion_limit = "256"]

//! Library surface of the prefrontal-core module, exposing the pieces that
//! integration tests (and, later, the bin) consume. The subc-wire serving binary
//! lives in `main.rs`; this lib currently exposes the host-bridge CONSUMER (the
//! outbound seam the manager logic will use to invoke host effects once it moves
//! module-side).

// `entrypoint.rs` says the same for the program; a build with `--lib` alone sees only this one.
#[cfg(all(test, not(all(feature = "fault-seams", feature = "test-support"))))]
compile_error!(
    "The tests of ck-prefrontal need two features. Run `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins`."
);

// Cargo builds the crates below with their test code for every test of this package, and this
// library then has to have its own.
#[cfg(not(any(test, feature = "test-support")))]
prefrontal_base::refuse_test_support_below!(
    "The tests of this package need two features. Run `cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --lib --bins`."
);

pub use prefrontal_base::activity_ledger;
pub mod ability_automations;
pub mod ability_guides;
pub mod mail_assignments;
pub mod mail_guides;
pub use prefrontal_base::aft_direct;
pub mod agent_configuration;
pub mod persona_authoring;
mod plugin_access;
mod plugin_skills;
pub mod restore;
pub use prefrontal_base::agent_details;
pub use prefrontal_base::agent_facts;
pub use prefrontal_base::agent_identity_consumer;
pub use prefrontal_base::agent_identity_relay;
pub use prefrontal_base::agent_persona;
pub mod agent_hire_start;
#[cfg(feature = "test-support")]
pub use agent_hire_start::sample_runner;
pub use agent_hire_start::CatalogHireRetryDeadline;
pub mod agent_move;
pub use prefrontal_base::agent_registry_ops;
pub use prefrontal_base::attestation;
pub use prefrontal_base::call_keepalive;
pub mod tool_wait_budget;

#[cfg(test)]
pub(crate) use prefrontal_base::broca_refusal_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::log_capture;
#[cfg(any(test, feature = "test-support"))]
pub mod persona_selection_test_support;
// The binary's tests use these fixtures too, through the crate's test-support feature.
#[cfg(any(test, feature = "test-support"))]
pub mod identity_test_support;
#[cfg(any(test, feature = "test-support"))]
pub mod module_hook_fixture;
#[cfg(any(test, feature = "test-support"))]
pub mod room_hub_test_support;
#[cfg(any(test, feature = "test-support"))]
pub mod runtime_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod test_runtime;
pub use prefrontal_base::work_run_state;

pub use prefrontal_base::artifact_preservation;
pub use prefrontal_base::artifacts_v2;
pub use prefrontal_base::ask_attachment_refresh;
pub(crate) use prefrontal_base::ask_reminder;
pub use prefrontal_base::ask_render;
pub use prefrontal_base::athena_render;
pub use prefrontal_base::attachment_full;
pub use prefrontal_base::attachment_thumbnail;
pub use prefrontal_base::attachments;
pub use prefrontal_base::basal_core_client;
pub use prefrontal_base::content_lists;
pub use prefrontal_base::engram_catalog;
pub use prefrontal_base::entorhinal_residence;
pub use prefrontal_base::entorhinal_residence_delivery;
pub use prefrontal_base::entorhinal_session_sync;
pub use prefrontal_base::entorhinal_sessions;
pub use prefrontal_base::parked_ask_prompt;
pub use prefrontal_base::user_profile;
// The binary owns the breaker lifecycle; the library needs only its shared
// signature prefix for supervised process failures.
pub use prefrontal_base::boot_breaker;
// Child processes with a hard deadline, for probes that must never hang their caller.
pub use prefrontal_base::bounded_process;
pub use prefrontal_base::build_budget;
pub use prefrontal_base::{head_directory, provider_consent_decision, route_open, BoxFuture};
pub mod bus;
pub mod room_mention;
pub(crate) use prefrontal_base::cache_policy;
pub use prefrontal_base::callosum_consumer;
pub mod fleet_share_client;
pub use prefrontal_base::carrier_ops;
pub use prefrontal_base::changed_text;
pub use prefrontal_base::consent_client;
pub use prefrontal_base::continue_from;
pub use prefrontal_base::core_config;
pub(crate) use prefrontal_base::core_context;
pub use prefrontal_base::project_worker_slots;
pub use prefrontal_base::tool_provider_wire;
pub use prefrontal_base::tool_result_diagnostics;
pub use prefrontal_base::tool_result_pages;
pub use prefrontal_campaign::campaign;
pub use prefrontal_campaign::campaign_waits;
pub(crate) use prefrontal_campaign::consult;

pub use prefrontal_base::ask_head;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_account_continue_samples;
pub use prefrontal_base::broca_ask;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_cache_write_split_samples;
#[cfg(test)]
mod broca_contract_0085_tests;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_contract_0748_fixtures;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_generation_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_head_provider_code_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_media_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_provider_fallback_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_queued_refusal_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_read_role_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_refusal_class_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_rich_ui_stamp_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_run_awaits_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_run_provider_code_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_runaway_loop_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::not_delivered_step2_samples;
#[cfg(any(test, feature = "test-support"))]
pub mod thalamus_run_media_limit_samples_tests;

#[cfg(test)]
pub(crate) use prefrontal_base::broca_open_transient_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_send_ids_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_service_tier_samples;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use prefrontal_base::broca_session_change_fixtures;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_tool_outage_samples;
#[cfg(test)]
pub(crate) use prefrontal_base::broca_turn_system_samples;
pub(crate) use prefrontal_base::clock;
#[cfg(any(test, feature = "test-support"))]
#[path = "consent_test_support_tests.rs"]
pub mod consent_test_support;
pub use prefrontal_base::daemon_log;
pub mod data_folder {
    use cortexkit_store_types::StorageDescriptor;
    use prefrontal_core_store::AlfonsoCoreStore;

    pub use prefrontal_base::data_folder::OpenFailure;

    pub fn open_cut_release(
        descriptor: &StorageDescriptor,
    ) -> Result<AlfonsoCoreStore, OpenFailure> {
        prefrontal_base::data_folder::open_cut_release(descriptor, env!("CARGO_PKG_VERSION"))
    }
}
pub use prefrontal_base::delivery;
pub use prefrontal_base::delivery_review;
pub use prefrontal_base::delivery_snapshot;
pub use prefrontal_base::deployment_measurement;
pub use prefrontal_base::digest_events;
pub(crate) use prefrontal_base::digest_hex;
pub use prefrontal_base::disk_truth;
pub use prefrontal_base::effect_dispatch;
pub use prefrontal_base::enqueue_gate;
pub use prefrontal_base::fetch_plan;
pub use prefrontal_base::finalization_contract;
pub use prefrontal_base::fleet_status;
pub use prefrontal_base::flow_package_resolve;
pub use prefrontal_base::flow_reconcile;
pub use prefrontal_base::flow_relay;
pub use prefrontal_base::flow_service;
pub use prefrontal_base::forwarding_provider;
pub use prefrontal_base::gather;
#[cfg(test)]
pub(crate) use prefrontal_base::git_input;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use prefrontal_base::git_policy;
pub use prefrontal_base::harness_attach;
pub use prefrontal_base::harness_controls;
pub use prefrontal_base::harness_delivery_ops;
pub use prefrontal_base::harness_display;
pub use prefrontal_campaign::gather_evidence;
pub use prefrontal_campaign::gather_prompt;
pub mod head_reader;
pub use prefrontal_base::head_tools;
pub(crate) use prefrontal_base::heap_future;
pub mod freed_memory;
#[cfg(feature = "heap-profile")]
pub mod heap_profile;
pub use prefrontal_base::inbox;
mod inbox_account_gate;
pub use prefrontal_base::inbox_service;
pub use prefrontal_base::jsonc;
pub use prefrontal_base::knowhow;
pub use prefrontal_base::llm_runner_consumer;
pub use prefrontal_base::lock_recovery;
pub use prefrontal_base::log_throttle;
pub use prefrontal_base::machine_binding;
pub mod health_report;
pub mod manager_runtime;
pub(crate) use prefrontal_base::message_marks;
pub use prefrontal_base::module_notice;
pub use prefrontal_base::notice_app;
pub use prefrontal_base::notify;
pub use prefrontal_base::op_error;
pub use prefrontal_base::operator_file;
pub use prefrontal_base::outbound_scope;
pub use prefrontal_base::page_bundle;
pub use prefrontal_base::peer_thread;
pub mod module_permissions;
mod plan_refresh_requests;
pub use prefrontal_base::presence_delivery;
pub(crate) use prefrontal_base::routing_wait;
pub use prefrontal_base::runner_head;
pub use prefrontal_base::runner_head_refresh;
pub mod harness_move_clients;
pub mod runner_head_runtime;
pub use prefrontal_base::runner_head_status;
pub use prefrontal_base::runner_head_tools;
pub(crate) use prefrontal_base::runner_session_release;
pub use prefrontal_base::schedule_driver_contract;
pub(crate) use prefrontal_base::system_reminder;
pub use runner_head_runtime::prompt_delivery_result;
#[cfg(any(test, feature = "test-support"))]
pub use runner_head_runtime::window_check::TestCanaryRunner;
pub mod say;
pub use prefrontal_base::scenario;
pub mod scenario_routing;
mod scenario_runtime;
pub use prefrontal_base::session_ref;
pub(crate) use prefrontal_base::test_paths;
pub use prefrontal_base::work_graph_read;
pub mod work_score_report;
pub use prefrontal_base::work_title;
pub use prefrontal_base::work_unsettled;
#[cfg(any(test, feature = "test-support"))]
pub mod worker_role_acceptance;
pub mod worker_roles;
pub use prefrontal_base::worker_tools;
// The board renderer is public in the library so the integration tests can
// call the same code `board(show)` uses.
pub(crate) use prefrontal_base::background_owner;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use prefrontal_base::board_notices;
pub use prefrontal_base::board_render;
pub use prefrontal_base::catalog_blob;
pub use prefrontal_base::catalog_consumer;
pub use prefrontal_base::catalog_flow;
pub use prefrontal_base::catalog_generation;
pub use prefrontal_base::catalog_skill;
pub use prefrontal_base::codemode_head;
pub use prefrontal_base::codemode_scope;
pub use prefrontal_base::execution_binding;
pub use prefrontal_base::flow_notice;
pub use prefrontal_base::flow_sinks;
pub use prefrontal_base::flow_templates;
pub use prefrontal_base::flow_wait_resolve;
pub use prefrontal_base::markers;
pub use prefrontal_base::module_config;
pub use prefrontal_base::peer_presence;
pub use prefrontal_base::peer_render;
pub use prefrontal_base::primary_session_evidence;
pub use prefrontal_base::{flow_owner_cards, flow_owner_notice};
pub mod persona;
pub use prefrontal_base::persona_flows_ops;
pub use prefrontal_base::persona_render;
pub use prefrontal_base::persona_service;
pub use prefrontal_base::policy;
pub use prefrontal_base::policy_ops;
pub use prefrontal_base::presence;
pub use prefrontal_base::project_resolve;
pub use prefrontal_base::project_revalidation;
pub use prefrontal_base::project_root_guard;
pub use prefrontal_base::projects_consumer;
pub use prefrontal_base::provider;
pub use prefrontal_base::push_auth;
pub mod confirmation_push;
mod phone_push;
mod push_gates;
pub mod push_redispatch;
pub use prefrontal_base::push_sender;
pub use prefrontal_base::reconcile_driver;
pub use prefrontal_base::redrive_probe;
pub use prefrontal_base::relay_custody;
pub use prefrontal_base::remote_exec_policy;
pub use prefrontal_base::remote_workspaces;
pub use prefrontal_base::request_liveness;
pub use prefrontal_base::residence;
pub use prefrontal_base::revalidation;
pub use prefrontal_base::reviews;
pub use prefrontal_base::rich_ui_carrier;
pub use prefrontal_base::room_service;
pub use prefrontal_base::rooms_render;
pub use prefrontal_base::routing_cooldown;
#[cfg(test)]
use prefrontal_base::routing_fixture_bodies;
pub(crate) use prefrontal_base::routing_report;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_test_fixtures_tests.rs"]
pub mod routing_test_fixtures;
pub use prefrontal_base::routing_wire;
pub use prefrontal_base::runtime_lag;
pub use prefrontal_base::schedule_driver;
pub use prefrontal_base::scope_bind_proof;
pub use prefrontal_base::scope_owner;
pub use prefrontal_base::session_activity;
pub mod project_files_watch;
pub mod session_notice;
pub mod spend_limit_notices;
pub use prefrontal_base::shutdown;
pub use prefrontal_base::sidekick;
pub(crate) use prefrontal_base::sidekick_answers;
pub(crate) use prefrontal_base::sidekick_lane_plan;
pub(crate) use prefrontal_base::sidekick_task_progress;
pub mod diagnostic_ops;
pub mod sidekick_module_stop;
pub mod spec;
pub mod startup_args;
pub use prefrontal_base::status_line;
pub mod store_set_back;
pub use prefrontal_base::structured_output;
pub(crate) use prefrontal_base::subscription_hub;
pub(crate) use prefrontal_base::task_lifecycle;
pub use prefrontal_base::user_commands;
pub use prefrontal_base::work_output_render;
pub use prefrontal_base::work_view_render;
pub use prefrontal_base::workspace_document;
#[doc(hidden)]
pub use task_lifecycle::brief_validation::validate as validate_worker_brief;
pub use task_lifecycle::execution_facts::add_routing_facts as add_execution_routing_facts;
pub use worker_liveness::idle_wait::display as execution_idle_status;
// The binary advertises the run-event render op without owning its module.
pub use prefrontal_base::reader_result;
pub use prefrontal_base::short_model_calls;
pub use prefrontal_base::task_output;
pub(crate) use prefrontal_base::wake_external_events;
pub use prefrontal_base::wake_ops;
pub use prefrontal_base::web_search_relay;
pub use prefrontal_base::window_check;
pub(crate) use prefrontal_base::worker_liveness;
pub(crate) use prefrontal_base::worker_prompt;
pub use prefrontal_base::worktree;
pub use prefrontal_base::worktree_reclaim;
pub(crate) use prefrontal_base::worktree_runtime;
pub use wake_external_events::post_thread_chain;
#[doc(hidden)]
pub use wake_external_events::produce_room_posts as produce_room_posts_for_replay;

pub use prefrontal_base::diagnostics_findings;
#[cfg(test)]
pub(crate) use prefrontal_base::diagnostics_unshipped;
pub use prefrontal_base::diagnostics_writes;
pub use prefrontal_base::flow_scope_gate;
pub use prefrontal_base::work_status;

pub(crate) use prefrontal_base::tracked_io;

// Keep repository-wide source checks in the library test target so the regular
// Linux unit-test lane exercises them as well as the integration gate.
#[cfg(test)]
mod campaign_boundary_tests;
#[cfg(test)]
#[path = "disclaimed_spawn_census_tests.rs"]
mod disclaimed_spawn_census;
#[cfg(test)]
#[path = "launch_nonce_source_scan_tests.rs"]
mod launch_nonce_source_scan;
#[cfg(test)]
#[path = "route_consumer_census_tests.rs"]
mod route_consumer_census;
// Counts heap bytes per thread so a unit test can prove memory stays bounded.
#[cfg(test)]
use prefrontal_base::test_heap;

pub use prefrontal_base::tool_provider_errors;

pub use prefrontal_base::catalog_follower;

pub use prefrontal_base::session_lock;

#[cfg(test)]
mod campaign_restamp_tests;

#[cfg(any(test, feature = "test-support"))]
use prefrontal_base::test_support;

// Debug builds also need it: the e2e test bus's stand-in rooms hub seals with it.
#[cfg(any(test, feature = "test-support", debug_assertions))]
pub mod scratch_seal;

#[cfg(any(test, feature = "test-support"))]
pub mod sidekick_test_fixtures;
