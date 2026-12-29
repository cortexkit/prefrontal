//! The work service and its task-lifecycle operations.

mod boot_recovery;
pub mod brief_validation;
pub mod broca_provider_retry;
pub mod broca_resume;
mod capture_wait;
mod checkout_state;
mod closed_execution_reclaim;
#[cfg(any(test, feature = "test-support"))]
#[path = "closeout_ordering_tests.rs"]
pub mod closeout_ordering;
pub mod coding_worker_admission;
pub mod comparison_argument;
pub mod deleted_texts;
pub mod execution_facts;
pub mod failure_reason;
mod first_send_plan;
mod held_launch;
pub mod safety_note;
pub(crate) use crate::inherited_capabilities;
pub mod launch_admission;
mod launch_files_notice;
pub(crate) mod mason_role;
mod pinned_quota;
mod recovery;
pub mod retry_queue;
mod run_failure;
mod run_overlay;
pub mod runner_calls;
mod runner_control_overlays;
pub mod runner_wait;
pub mod settlement_timing;
pub mod show_read;
mod worker_catalog_drive;
mod worker_catalog_stop;
pub mod worker_plan_admission;
pub use crate::state_token;
pub mod work_attachments;
pub mod work_list;
pub use crate::git_policy::work_list_git;
pub mod worker_read;
pub mod worker_visibility;
mod worktree_include_notice;

pub use recovery::{DeliveryBackfillScope, TaskLifecycle, TaskLifecycleRecoverySeam};
mod diagnostics_task;
pub(crate) use crate::work_run_state::decode_run_state;
#[cfg(any(test, feature = "test-support"))]
pub use crate::work_run_state::RUN_STATE_PARSES;
pub use diagnostics_task::{diagnostics_task_record, parse_llm_runner_run_state};

#[path = "../quota_wait_notice.rs"]
pub mod quota_wait_notice;
pub mod retry_messages;
#[path = "delivery_items.rs"]
pub mod work_delivery_items;
#[path = "launch_items.rs"]
pub mod work_launch_items;
pub mod work_params;
#[path = "ports.rs"]
pub mod work_ports;
#[path = "prompt_items.rs"]
pub mod work_prompt_items;
#[path = "recovery_items.rs"]
pub mod work_recovery_items;
#[path = "service.rs"]
pub mod work_service;
#[path = "service_cancel.rs"]
pub mod work_service_cancel;
#[path = "service_commit_map_restamp.rs"]
mod work_service_commit_map_restamp;
#[path = "service_completion.rs"]
pub mod work_service_completion;
#[path = "service_launch.rs"]
pub mod work_service_launch;
#[path = "service_prompt_recovery.rs"]
pub mod work_service_prompt_recovery;
#[path = "service_prompts.rs"]
pub mod work_service_prompts;
#[path = "service_queries.rs"]
pub mod work_service_queries;
#[path = "service_queue.rs"]
pub mod work_service_queue;
#[path = "service_recovery_passes.rs"]
pub mod work_service_recovery_passes;
#[path = "service_runner_recovery.rs"]
pub mod work_service_runner_recovery;
#[path = "service_session_events.rs"]
pub mod work_service_session_events;
#[path = "service_session_recovery.rs"]
pub mod work_service_session_recovery;
#[path = "service_session_setup.rs"]
pub mod work_service_session_setup;
#[path = "service_settlement.rs"]
pub mod work_service_settlement;
#[path = "service_show.rs"]
pub mod work_service_show;
#[path = "service_status_poll.rs"]
pub mod work_service_status_poll;
#[path = "service_worker_terminal.rs"]
pub mod work_service_worker_terminal;
#[path = "session_items.rs"]
pub mod work_session_items;
#[path = "settlement_items.rs"]
pub mod work_settlement_items;
mod work_show_columns;
#[cfg(any(test, feature = "test-support"))]
pub mod work_test_support;
#[path = "../working_set.rs"]
pub mod working_set;
