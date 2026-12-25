//! Runtime-bound tests for the runner consumer and worker liveness. See the parent
//! module for why they live here.

mod attribution_oneshot;
mod broca_runaway_loop;
pub(crate) mod llm_runner_consumer;
mod llm_runner_consumer_broca_app_readers;
mod llm_runner_consumer_broca_call_outcomes;
pub(crate) mod llm_runner_consumer_broca_contract_0085;
mod llm_runner_consumer_broca_contract_0811_core;
pub(crate) mod llm_runner_consumer_broca_contract_0821;
mod llm_runner_consumer_broca_contract_named_speaker;
pub(crate) mod llm_runner_consumer_broca_describe_step_events;
mod llm_runner_consumer_broca_head_cut;
mod llm_runner_consumer_broca_head_selection;
mod llm_runner_consumer_broca_model_fallback;
pub(crate) mod llm_runner_consumer_broca_notice_keep;
pub(crate) mod llm_runner_consumer_broca_persistent_reasoning;
pub(crate) mod llm_runner_consumer_broca_read_role;
mod llm_runner_consumer_broca_runner_0842;
mod llm_runner_consumer_broca_step_liveness;
pub(crate) mod llm_runner_consumer_ephemeral_route;
pub(crate) mod llm_runner_consumer_host_parts_0846;
mod llm_runner_consumer_inbox_send;
mod llm_runner_consumer_mode3_contract;
mod llm_runner_consumer_notice_restart;
mod llm_runner_consumer_oneshot_terminal;
mod llm_runner_consumer_routing_usage;
mod llm_runner_consumer_send_early;
mod llm_runner_consumer_send_follow;
mod llm_runner_consumer_steer_revival;
pub(crate) mod llm_runner_consumer_stream;
mod llm_runner_consumer_stream_broca_contract_0811;
mod llm_runner_consumer_stream_budget;
mod llm_runner_consumer_stream_held_calls_status;
mod llm_runner_consumer_stream_subscribe_flatten;
mod llm_runner_consumer_stream_tool_refetch;
mod llm_runner_consumer_thalamus;
mod llm_runner_consumer_user_command;
pub(crate) mod llm_runner_reader_checks_0_10_40;
pub(crate) mod thalamus_send_awaits_drain;
pub(crate) mod worker_liveness;

mod history_release;
mod llm_runner_consumer_observation;
mod runner_session_release;
