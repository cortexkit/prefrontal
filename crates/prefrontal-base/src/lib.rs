#![recursion_limit = "256"]

//! The work service, worker watching, checkout lifecycle, code programs and head tools of the
//! Prefrontal runtime.

/// Stops the build of a crate that lacks its own `test-support` feature while this crate has it,
/// with a message that says what to do. The compiler would report missing trait methods instead.
/// Without the feature here the macro does nothing.
#[cfg(feature = "test-support")]
#[macro_export]
macro_rules! refuse_test_support_below {
    ($message:literal) => {
        compile_error!($message);
    };
}
#[cfg(not(feature = "test-support"))]
#[macro_export]
macro_rules! refuse_test_support_below {
    ($message:literal) => {};
}

pub mod activity_ledger;
pub mod aft_direct;
pub mod agent_details;
pub use prefrontal_ground::agent_facts;
pub use prefrontal_ground::{
    attachments_runtime_items, attachments_runtime_methods, cadence_methods, session_lock,
    throttled, wake_external_events_runtime_items, wake_external_events_runtime_methods,
};
pub use prefrontal_runners::{
    llm_runner_consumer_runtime_items, llm_runner_consumer_runtime_methods,
};
pub mod agent_hire;
pub mod agent_identity_consumer;
pub mod agent_identity_relay;
pub mod agent_persona;
pub use prefrontal_ground::agent_purpose;
pub use prefrontal_runners::agent_project;
pub use prefrontal_runners::agent_registry_ops;
pub mod agent_supervisor;
pub use prefrontal_ground::artifact_preservation;
pub use prefrontal_ground::artifacts_v2;
pub use prefrontal_runners::ask_attachment_refresh;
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
pub mod awake_time;
pub use prefrontal_ground::background_owner;
pub use prefrontal_ground::basal_core_client;
pub use prefrontal_ground::board_render;
pub use prefrontal_ground::boot_breaker;
pub use prefrontal_ground::bounded_process;
pub use prefrontal_runners::awaited_work_state;
pub use prefrontal_runners::board_notices;
pub mod broca_ask;
pub use prefrontal_ground::build_budget;
pub use prefrontal_ground::head_directory;
pub use prefrontal_ground::provider_consent_decision;
pub use prefrontal_ground::route_open;
pub use prefrontal_ground::BoxFuture;
pub use prefrontal_runners::broca_provider_retry;
pub use prefrontal_runners::broca_resume;
pub use prefrontal_runners::completion_notice;
pub use prefrontal_runners::inherited_capabilities;
pub use prefrontal_runners::mason_text;
/// The bus, joined by the hand-off that needs the inbox.
pub mod bus {
    pub use crate::bus_handoff as handoff;
    pub use prefrontal_runners::bus::*;
}
pub mod bus_handoff;
pub use prefrontal_ground::call_keepalive;
pub use prefrontal_ground::callosum_consumer;
pub use prefrontal_runners::cache_policy;
pub mod carrier_ops;
pub use prefrontal_ground::catalog_blob;
pub use prefrontal_ground::catalog_flow;
pub use prefrontal_ground::catalog_follower;
pub use prefrontal_ground::catalog_generation;
#[cfg(test)]
pub(crate) use prefrontal_ground::catalog_github_skill;
pub use prefrontal_ground::catalog_skill;
pub use prefrontal_ground::catalog_version;
pub use prefrontal_ground::cause_answer;
pub mod checkouts;
pub use prefrontal_ground::changed_text;
pub use prefrontal_ground::clock;
pub use prefrontal_runners::catalog_consumer;
pub use prefrontal_runners::catalog_install;
pub(crate) use prefrontal_runners::catalog_package_persona;
pub use prefrontal_runners::codemode_head;
pub mod codemode_scope;
pub use prefrontal_ground::command_deadline;
pub use prefrontal_ground::commit_tree;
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
pub use prefrontal_ground::engram_catalog;
pub use prefrontal_ground::enqueue_gate;
pub use prefrontal_ground::entorhinal_residence;
pub use prefrontal_ground::entorhinal_route;
pub use prefrontal_ground::entorhinal_session_service;
pub use prefrontal_runners::effect_dispatch;
pub use prefrontal_runners::entorhinal_residence_delivery;
pub use prefrontal_runners::entorhinal_session_sync;
pub use prefrontal_runners::entorhinal_sessions;
pub mod execution_binding;
pub use prefrontal_ground::external_rooms;
pub use prefrontal_runners::fetch_plan;
pub use prefrontal_runners::finalization_contract;
pub mod fleet_status;
pub use prefrontal_ground::flow_approvals;
pub mod flow_notice;
pub mod flow_owner_cards;
pub mod flow_owner_notice;
pub use prefrontal_ground::flow_presence;
pub use prefrontal_ground::flow_relay;
pub use prefrontal_runners::flow_package_resolve;
pub use prefrontal_runners::flow_read_scope;
pub use prefrontal_runners::flow_reconcile;
pub mod flow_scope_gate;
pub mod flow_service;
pub mod flow_sinks;
pub use prefrontal_ground::flow_templates;
pub mod flow_wait_resolve;
pub use prefrontal_ground::folder_browse;
pub use prefrontal_ground::gather;
pub use prefrontal_ground::git_input;
pub use prefrontal_ground::git_numstat;
pub use prefrontal_ground::git_policy;
pub use prefrontal_ground::harness_attach;
pub use prefrontal_ground::harness_controls;
pub use prefrontal_ground::harness_delivery_ops;
pub use prefrontal_ground::harness_display;
pub use prefrontal_runners::forwarding_provider;
pub mod harness_move;
pub mod head_tools;
pub use prefrontal_ground::head_workspace;
pub use prefrontal_ground::heap_future;
pub mod health_snapshot;
pub use prefrontal_ground::host_boot;
pub use prefrontal_ground::host_name;
pub use prefrontal_runners::history_part_release;
#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::host_text_tests;
pub mod import_run;
pub use prefrontal_runners::inbox;
pub mod inbox_service;
pub use prefrontal_ground::internal_docs;
pub use prefrontal_ground::jsonc;
/// Knowhow, including the skills written for the tools an agent may use.
pub mod knowhow {
    pub use crate::knowhow_tool_skills as tool_skills;
    pub use prefrontal_ground::knowhow::*;
}
pub mod knowhow_tool_skills;
/// The runner client, joined by the work service's calls to it.
pub mod llm_runner_consumer {
    pub use crate::task_lifecycle::runner_calls as llm_runner_service;
    pub use prefrontal_runners::llm_runner_consumer::*;
}
pub use prefrontal_ground::lock_recovery;
pub use prefrontal_ground::log_throttle;
pub use prefrontal_ground::machine_binding;
pub use prefrontal_ground::manager_runtime;
pub use prefrontal_ground::markdown_code;
pub use prefrontal_ground::markers;
pub use prefrontal_ground::module_config;
#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::llm_runner_consumer_host_parity_wave1_tests;
pub use prefrontal_runners::message_marks;
pub mod module_notice;
pub mod notice_app;
pub use prefrontal_runners::notify;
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
pub use prefrontal_runners::persona;
pub mod persona_flows_ops;
pub use prefrontal_ground::persona_render;
pub use prefrontal_ground::persona_skill;
pub use prefrontal_ground::policy;
pub use prefrontal_runners::persona_service;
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
pub use prefrontal_ground::push_auth;
pub use prefrontal_ground::push_sender;
pub use prefrontal_ground::reader_result;
pub use prefrontal_ground::reconcile_driver;
pub use prefrontal_runners::provider;
pub mod redrive_probe;
pub use prefrontal_ground::relay_custody;
pub use prefrontal_ground::remote_exec_policy;
pub use prefrontal_ground::remote_workspaces;
pub use prefrontal_ground::repository;
pub mod request_liveness;
pub use prefrontal_ground::residence;
pub use prefrontal_ground::revalidation;
pub use prefrontal_ground::revision_token;
pub use prefrontal_ground::rich_ui_carrier;
pub use prefrontal_runners::reviews;
pub mod room_service;
pub use prefrontal_ground::rooms_render;
pub use prefrontal_ground::routing_target;
pub use prefrontal_ground::routing_wire;
pub use prefrontal_ground::runner_bind_identity;
pub use prefrontal_ground::runner_head_runtime;
pub use prefrontal_runners::routing_cooldown;
#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::routing_fixture_bodies;
pub use prefrontal_runners::routing_operation_scope;
pub use prefrontal_runners::routing_pool;
pub use prefrontal_runners::routing_report;
pub use prefrontal_runners::routing_wait;
pub use prefrontal_runners::run_catalog;
pub use prefrontal_runners::runner_head;
pub use prefrontal_runners::runner_head_refresh;
pub mod runner_head_status;
pub use prefrontal_ground::runtime_lag;
pub use prefrontal_runners::runner_head_tools;
pub use prefrontal_runners::runner_outage;
pub use prefrontal_runners::runner_session_release;
pub use prefrontal_runners::say;
pub mod scenario;
pub use prefrontal_ground::schedule_driver;
pub use prefrontal_ground::schedule_driver_contract;
pub use prefrontal_ground::scope_bind_proof;
pub use prefrontal_ground::scope_pokes;
pub use prefrontal_ground::scope_record;
pub use prefrontal_ground::session_activity;
pub use prefrontal_ground::session_notice;
pub use prefrontal_ground::session_ref;
#[cfg(test)]
pub(crate) use prefrontal_ground::shell_command;
pub use prefrontal_ground::short_model_calls;
pub use prefrontal_ground::shutdown;
pub use prefrontal_ground::sidekick_answers;
pub use prefrontal_ground::sidekick_task_progress;
pub use prefrontal_ground::skill_inventory;
pub use prefrontal_runners::scope_owner;
pub use prefrontal_runners::sealed_part_registration;
pub use prefrontal_runners::session_description;
pub use prefrontal_runners::sidekick;
pub use prefrontal_runners::sidekick_lane_plan;
pub mod spec_attempts;
pub use prefrontal_ground::state_token;
pub use prefrontal_ground::status_line;
pub use prefrontal_ground::store_clock;
pub use prefrontal_runners::structured_output;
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
pub use prefrontal_ground::wake_external_events;
pub use prefrontal_runners::user_commands;
pub use prefrontal_runners::user_profile;
pub mod wake_ops;
pub use prefrontal_ground::web_search_relay;
pub use prefrontal_ground::window_check;
pub use prefrontal_ground::work_allow_paths;
pub mod work_graph_read;
pub use prefrontal_ground::work_output_render;
pub use prefrontal_runners::work_run_state;
pub mod work_status;
pub use prefrontal_ground::work_title;
pub mod work_unsettled;
#[path = "render/work_view/mod.rs"]
pub mod work_view_render;
pub mod worker_describe;
pub use prefrontal_ground::worker_escape;
pub mod worker_liveness;
pub use prefrontal_ground::worker_prompt;
pub use prefrontal_runners::worker_run_limits;
pub use prefrontal_runners::worker_tools;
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
pub use prefrontal_runners::broca_account_continue_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_cache_write_split_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_contract_0748_fixtures;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_generation_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_head_provider_code_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_held_calls_status_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_media_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_model_fallback_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_provider_fallback_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_queued_refusal_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_read_role_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_refusal_class_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_rich_ui_stamp_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_run_awaits_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_run_error_cause_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_run_provider_code_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_runaway_loop_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::thalamus_output_limit_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::thalamus_tool_result_errors_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::runner_restart_resume_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::not_delivered_step2_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_open_transient_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_plan_notes_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_ground::broca_send_ids_samples;

#[cfg(any(test, feature = "test-support"))]
pub use prefrontal_runners::broca_service_tier_samples;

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

pub mod worker_control;
mod worker_pause;
