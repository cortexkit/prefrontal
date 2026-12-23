//! Runtime-bound tests for the remaining areas. See the parent module for why
//! they live here.

mod agent_sync;
pub(crate) mod attachments;
mod board_notices;
mod bus_broca_run_events;
mod carrier_ops;
mod diagnostics_findings;
mod diagnostics_writes;
mod digest_events;
mod engram_catalog;
mod fetch_plan;
pub(crate) mod fetch_plan_compaction;
mod fetch_plan_system_text_facts;
mod flow_notice;
mod flow_owner_notice;
pub(crate) mod forwarding_provider;
mod forwarding_provider_system_text;
pub(crate) mod head_tools;
mod head_tools_lifecycle;
mod head_tools_rich_ui;
mod head_tools_sidekick_relay;
pub(crate) mod inbox_runner_head_queue;
#[cfg(unix)]
mod private_state;
pub(crate) mod push_auth;
mod quota_wait_notice;
mod render_work_view_transcript;
mod runner_head;
mod say;
mod scope_owner_rich_ui;
