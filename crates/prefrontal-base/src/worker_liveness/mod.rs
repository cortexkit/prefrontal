//! Worker liveness checks and recovery.

pub(crate) mod completion_retry;
#[cfg(any(test, feature = "test-support"))]
#[path = "completion_sweep_reads_tests.rs"]
pub mod completion_sweep_reads;
pub mod degeneration;
pub mod drains_pass;
pub mod host_crash;
pub mod idle_wait;
#[cfg(target_os = "macos")]
use crate::worktree::native_process;
pub mod owned_stall;
mod progress_files;
mod runtime;
pub mod stall_watchdog;
pub mod tool_wait_diagnostics;

pub use crate::worker_run_limits::PROVIDER_QUOTA_EXHAUSTED;
pub use degeneration::DEGENERATE_OUTPUT;
pub use runtime::{
    attempt_error_is_provider_refused, is_interrupted_run_code, last_user_is_finalizing,
    newest_assistant_provider_quota, parse_host_rate_limit_text, worker_liveness_items,
    FinalizedWorkerSession, FinalizedWorkerSessionClose, INTERRUPTED_RUN_GRACE_CODE,
    MODEL_OUTPUT_TRUNCATED, RUN_INTERRUPTED,
};
pub use stall_watchdog::StallWatchdogRuntime;

pub mod service_items;

#[path = "service_recovery.rs"]
pub mod worker_liveness_service_recovery;
#[path = "service_stalls.rs"]
pub mod worker_liveness_service_stalls;
#[path = "service_watch.rs"]
pub mod worker_liveness_service_watch;
