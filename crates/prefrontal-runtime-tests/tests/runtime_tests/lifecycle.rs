//! Runtime-bound tests for task lifecycle and worker pause.

mod brief_validation;
#[cfg(unix)]
mod completion_harvest;
pub(crate) mod task_lifecycle;
mod task_lifecycle_admission_refusal;
mod task_lifecycle_broca_run_provider_code;
mod task_lifecycle_broca_runaway_loop;
mod task_lifecycle_chat_end;
mod task_lifecycle_initial_prompt_size;
mod task_lifecycle_model_refusal_retry;
mod task_lifecycle_paused_prompt;
mod task_lifecycle_prompt_session;
mod task_lifecycle_refused_continuation;
mod task_lifecycle_refused_send;
mod task_lifecycle_safety_note;
mod task_lifecycle_substrate_wait;
mod task_lifecycle_user_pin_origin;
mod task_lifecycle_work_list_paging;
mod worker_pause;
mod worker_pause_audit;

mod work_session_items;
