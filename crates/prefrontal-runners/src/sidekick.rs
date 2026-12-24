//! Sidekick: the module-served `sidekick` tool's lead engine (one lead
//! session per call that answers research itself, hands questions to parallel
//! readers, or runs a comment review), plus its diagnostic trace metadata.

pub mod comment_output;
pub mod inflight;
pub mod lanes;
pub mod task_role_pin;
pub mod worker_role;

use std::time::Duration;

/// The longest a foreground call waits for its answer before replying
/// `pending`. It stays below the catalog's `reply.max_ms` of 120 s, the floor
/// Broca waits for a tool reply, so a worker's call always returns before
/// Broca gives up on it, with room left to record the background request.
pub const FOREGROUND_WAIT: Duration = Duration::from_secs(100);

/// The catalog's declared reply bound for `sidekick`: Broca's 120 s dispatch
/// floor, the same bound `ask` declares.
pub const SIDEKICK_REPLY_MAX_MS: u64 = 120_000;

/// Inline research-reply ceiling, in estimated tokens (four bytes per token).
/// Shared by research response synthesis and detached-answer delivery.
pub const SIDEKICK_MAX_INLINE_TOKENS: usize = 8_000;

pub const SIDEKICK_KIND_NAME: &str = "Sidekick research";
