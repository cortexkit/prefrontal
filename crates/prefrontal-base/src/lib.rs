#![recursion_limit = "256"]

//! Domain and service modules used by the Prefrontal runtime.

pub mod activity_ledger;
pub mod aft_direct;
pub mod agent_details;
pub use prefrontal_ground::agent_facts;
pub use prefrontal_ground::{
    attachments_runtime_items, attachments_runtime_methods, cadence_methods, session_lock,
    throttled, wake_external_events_runtime_items, wake_external_events_runtime_methods,
};
pub mod agent_hire;
pub mod agent_identity_consumer;
pub mod agent_identity_relay;
pub mod agent_persona;
pub use prefrontal_ground::agent_purpose;
pub mod agent_registry_ops;
pub mod agent_supervisor;
pub use prefrontal_ground::agent_sync;
pub use prefrontal_ground::artifact_preservation;
pub use prefrontal_ground::artifacts_v2;
pub mod ask_attachment_refresh;
pub mod ask_head;
pub mod ask_reminder;
pub use prefrontal_ground::ask_render;
#[path = "render/athena/mod.rs"]
pub mod athena_render;
pub use prefrontal_ground::attachment_full;
pub use prefrontal_ground::attachment_thumbnail;
pub use prefrontal_ground::attachments;
pub mod attestation;
pub mod awaited_work;
pub use prefrontal_ground::background_owner;
pub use prefrontal_ground::basal_core_client;
pub mod board_notices;
pub use prefrontal_ground::board_render;
pub use prefrontal_ground::boot_breaker;
pub use prefrontal_ground::bounded_process;
pub mod broca_ask;
pub use prefrontal_ground::build_budget;
pub use prefrontal_ground::head_directory;
pub use prefrontal_ground::provider_consent_decision;
pub use prefrontal_ground::route_open;
pub use prefrontal_ground::BoxFuture;
/// The bus, joined by the parts that need the runner client and the inbox.
pub mod bus {
    pub use crate::bus_handoff as handoff;
    pub use prefrontal_ground::bus::*;

    pub mod broca_run_events {
        pub use prefrontal_ground::bus::broca_run_events::*;

        /// The hub that also drops core's cached run states (`RunViews`) when they go stale.
        pub type BrocaRunEvents = RunEventHub<crate::llm_runner_consumer::observation::RunViews>;
    }
}
pub mod bus_handoff;
pub mod cache_policy;
pub use prefrontal_ground::call_keepalive;
pub use prefrontal_ground::callosum_consumer;
pub mod carrier_ops;
pub use prefrontal_ground::catalog_blob;
pub mod catalog_consumer;
pub use prefrontal_ground::catalog_flow;
pub use prefrontal_ground::catalog_follower;
pub use prefrontal_ground::catalog_generation;
pub(crate) use prefrontal_ground::catalog_github_skill;
pub mod catalog_install;
pub(crate) mod catalog_package_persona;
pub use prefrontal_ground::catalog_skill;
mod catalog_use;
pub use prefrontal_ground::catalog_version;
pub use prefrontal_ground::changed_text;
pub use prefrontal_ground::clock;
pub mod codemode_head;
pub mod codemode_scope;
pub use prefrontal_ground::command_deadline;
pub use prefrontal_ground::consent_client;
pub mod content_lists;
pub mod continue_from;
pub use prefrontal_ground::core_config;
pub mod core_context;
#[cfg(test)]
mod cross_module_tests;
pub use prefrontal_ground::daemon_log;
pub use prefrontal_ground::data_folder;
pub use prefrontal_ground::data_home;
pub mod delivery;
pub use prefrontal_ground::delivery_review;
pub mod delivery_snapshot;
pub use prefrontal_ground::deployment_measurement;
pub mod diagnostics_findings;
pub mod diagnostics_unshipped;
pub use prefrontal_ground::diagnostics_writes;
pub use prefrontal_ground::digest_events;
pub use prefrontal_ground::digest_hex;
pub use prefrontal_ground::disk_truth;
pub mod effect_dispatch;
pub use prefrontal_ground::engram_catalog;
pub use prefrontal_ground::enqueue_gate;
pub use prefrontal_ground::entorhinal_residence;
pub mod entorhinal_residence_delivery;
pub use prefrontal_ground::entorhinal_route;
pub use prefrontal_ground::entorhinal_session_service;
pub mod entorhinal_session_sync;
pub mod entorhinal_sessions;
pub mod execution_binding;
pub use prefrontal_ground::external_rooms;
pub mod fetch_plan;
pub mod finalization_contract;
pub mod fleet_status;
pub use prefrontal_ground::flow_approvals;
pub mod flow_notice;
pub mod flow_owner_notice;
pub mod flow_package_resolve;
pub use prefrontal_ground::flow_presence;
pub mod flow_read_scope;
pub mod flow_reconcile;
pub use prefrontal_ground::flow_relay;
pub mod flow_scope_gate;
pub mod flow_service;
pub mod flow_sinks;
pub use prefrontal_ground::flow_templates;
pub mod flow_wait_resolve;
pub use prefrontal_ground::folder_browse;
pub mod forwarding_provider;
pub use prefrontal_ground::gather;
pub use prefrontal_ground::git_input;
pub use prefrontal_ground::git_numstat;
pub use prefrontal_ground::git_policy;
pub use prefrontal_ground::harness_attach;
pub use prefrontal_ground::harness_controls;
pub use prefrontal_ground::harness_delivery_ops;
pub use prefrontal_ground::harness_display;
pub mod harness_move;
pub mod head_tools;
pub use prefrontal_ground::head_workspace;
pub use prefrontal_ground::heap_future;
mod history_part_release;
pub use prefrontal_ground::host_boot;
pub use prefrontal_ground::host_scope;
#[cfg(test)]
#[path = "llm_runner_consumer/host_text_tests.rs"]
mod host_text_tests;
pub mod import_run;
pub mod inbox;
pub mod inbox_service;
pub use prefrontal_ground::internal_docs;
pub use prefrontal_ground::jsonc;
/// Knowhow, including the skills written for the tools an agent may use.
pub mod knowhow {
    pub use crate::knowhow_tool_skills as tool_skills;
    pub use prefrontal_ground::knowhow::*;
}
pub mod knowhow_tool_skills;
pub use prefrontal_ground::launch_nonce;
pub mod llm_runner_consumer;
#[cfg(test)]
mod llm_runner_consumer_host_parity_wave1_tests;
pub use prefrontal_ground::lock_recovery;
pub use prefrontal_ground::log_throttle;
pub use prefrontal_ground::machine_binding;
pub use prefrontal_ground::manager_runtime;
pub use prefrontal_ground::markdown_code;
pub use prefrontal_ground::markers;
pub mod message_marks;
pub use prefrontal_ground::module_bash;
pub use prefrontal_ground::module_config;
pub mod module_notice;
pub mod notice_app;
pub mod notify;
/// Operation errors, joined by the rows for open spec attempts.
pub mod op_error {
    pub use crate::spec_attempts::spec_open_attempt_rows;
    pub use prefrontal_ground::op_error::*;
}
pub use prefrontal_ground::operator_file;
pub use prefrontal_ground::outbound_scope;
pub mod page_bundle;
pub use prefrontal_ground::parked_ask_prompt;
pub use prefrontal_ground::peer_presence;
#[path = "render/peer/mod.rs"]
pub mod peer_render;
pub use prefrontal_ground::peer_thread;
pub mod persona;
pub mod persona_flows_ops;
pub use prefrontal_ground::persona_render;
pub mod persona_service;
pub use prefrontal_ground::persona_skill;
pub use prefrontal_ground::policy;
pub mod policy_ops;
pub use prefrontal_ground::presence;
pub use prefrontal_ground::presence_delivery;
pub use prefrontal_ground::primary_session_evidence;
pub use prefrontal_ground::private_state;
pub use prefrontal_ground::process_incarnation;
pub use prefrontal_ground::project_information;
pub mod project_resolve;
pub use prefrontal_ground::project_revalidation;
pub use prefrontal_ground::project_root_guard;
pub use prefrontal_ground::project_worker_slots;
pub use prefrontal_ground::projects_consumer;
pub use prefrontal_ground::prompt_path_tokens;
pub use prefrontal_ground::prose_sentences;
pub mod provider;
pub use prefrontal_ground::push_auth;
pub use prefrontal_ground::push_sender;
pub use prefrontal_ground::reader_result;
pub use prefrontal_ground::reconcile_driver;
pub mod redrive_probe;
pub use prefrontal_ground::relay_custody;
pub use prefrontal_ground::remote_exec_policy;
pub use prefrontal_ground::remote_workspaces;
pub use prefrontal_ground::repository;
pub mod request_liveness;
pub use prefrontal_ground::residence;
pub use prefrontal_ground::revalidation;
pub mod reviews;
pub use prefrontal_ground::revision_token;
pub use prefrontal_ground::rich_ui_carrier;
pub mod room_service;
pub use prefrontal_ground::rooms_render;
pub mod routing_cooldown;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_fixture_bodies_tests.rs"]
pub mod routing_fixture_bodies;
pub mod routing_operation_scope;
pub mod routing_pool;
pub mod routing_report;
pub use prefrontal_ground::routing_target;
pub mod routing_wait;
pub use prefrontal_ground::routing_wire;
pub use prefrontal_ground::runner_bind_identity;
pub mod runner_head;
pub mod runner_head_refresh;
pub use prefrontal_ground::runner_head_runtime;
pub mod runner_head_status;
pub mod runner_head_tools;
pub mod runner_session_release;
pub use prefrontal_ground::runtime_lag;
pub mod say;
pub mod scenario;
pub use prefrontal_ground::schedule_driver;
pub use prefrontal_ground::schedule_driver_contract;
pub use prefrontal_ground::scope_bind_proof;
pub mod scope_owner;
pub use prefrontal_ground::scope_pokes;
pub use prefrontal_ground::scope_record;
pub use prefrontal_ground::session_activity;
pub mod session_model;
pub use prefrontal_ground::session_notice;
pub use prefrontal_ground::session_ref;
#[cfg(test)]
pub(crate) use prefrontal_ground::shell_command;
pub use prefrontal_ground::short_model_calls;
pub use prefrontal_ground::shutdown;
pub mod sidekick;
pub use prefrontal_ground::sidekick_answers;
pub mod sidekick_lane_plan;
pub use prefrontal_ground::sidekick_task_progress;
pub use prefrontal_ground::skill_inventory;
pub mod spec_attempts;
pub use prefrontal_ground::state_token;
pub use prefrontal_ground::status_line;
pub mod structured_output;
pub mod subscription_hub;
pub use prefrontal_ground::system_reminder;
pub mod task_lifecycle;
pub use prefrontal_ground::task_output;
#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::test_heap;
pub use prefrontal_ground::test_mode;
pub use prefrontal_ground::test_paths;
pub use prefrontal_ground::text_bounds;
pub use prefrontal_ground::tool_provider_errors;
pub use prefrontal_ground::tool_provider_route;
pub use prefrontal_ground::tool_provider_wire;
pub mod tool_result_diagnostics;
pub use prefrontal_ground::tool_result_pages;
pub use prefrontal_ground::tracked_io;
pub use prefrontal_ground::upgrade_readiness;
pub mod user_commands;
pub mod user_profile;
pub mod wake_author;
pub use prefrontal_ground::wake_external_events;
pub mod wake_ops;
pub use prefrontal_ground::web_search_relay;
pub use prefrontal_ground::window_check;
pub use prefrontal_ground::work_allow_paths;
pub mod work_delegations;
pub mod work_graph_read;
pub use prefrontal_ground::work_output_render;
pub mod work_run_state;
pub mod work_status;
pub use prefrontal_ground::work_title;
pub mod work_unsettled;
#[path = "render/work_view/mod.rs"]
pub mod work_view_render;
pub mod worker_describe;
pub use prefrontal_ground::worker_escape;
pub mod worker_liveness;
pub use prefrontal_ground::worker_prompt;
pub mod worker_tools;
pub mod workspace_document;
pub use prefrontal_ground::worktree;
pub use prefrontal_ground::worktree_reclaim;
pub mod worktree_runtime;

pub use prefrontal_ground::user_home;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::consent_test_support;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_refusal_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::log_capture;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::runner_send_early_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_immediate_turn_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::send_promote_v2_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_0_7_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_account_continue_samples_tests.rs"]
pub mod broca_account_continue_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_cache_write_split_samples_tests.rs"]
pub mod broca_cache_write_split_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_contract_0748_fixtures_tests.rs"]
pub mod broca_contract_0748_fixtures;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_generation_samples_tests.rs"]
pub mod broca_generation_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_head_provider_code_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_held_calls_status_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_media_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_model_fallback_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_provider_fallback_samples_tests.rs"]
pub mod broca_provider_fallback_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_queued_refusal_samples_tests.rs"]
pub mod broca_queued_refusal_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_read_role_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_refusal_class_samples_tests.rs"]
pub mod broca_refusal_class_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_rich_ui_stamp_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_run_awaits_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_run_error_cause_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_run_provider_code_samples_tests.rs"]
pub mod broca_run_provider_code_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_runaway_loop_samples_tests.rs"]
pub mod broca_runaway_loop_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "thalamus_output_limit_samples_tests.rs"]
pub mod thalamus_output_limit_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::thalamus_tool_result_errors_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::runner_restart_resume_samples;

#[cfg(test)]
#[path = "thalamus_tool_routes_samples_tests.rs"]
mod thalamus_tool_routes_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::not_delivered_step2_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_open_transient_samples_tests.rs"]
pub mod broca_open_transient_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_plan_notes_samples_tests.rs"]
pub mod broca_plan_notes_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_send_ids_samples;

#[cfg(any(test, feature = "test-support"))]
#[path = "broca_service_tier_samples_tests.rs"]
pub mod broca_service_tier_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_session_change_fixtures;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_subscribe_flatten_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_tool_outage_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_turn_system_samples;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

mod worker_pause;
