//! Limits and terminal reasons of a worker run that the runner client and the work service share.

/// Wall-clock window the durable INITIAL-PROMPT effect (the worker's first task message) reconciles
/// before giving up. Bounded (not never-give-up): a `running` task whose first prompt never lands has
/// an escape: the zombie-start backstop fails it `zombie_start` (resumeAllowed) + aborts the bound
/// session, so the parent/router can re-dispatch. (A finalization wake, by contrast, redrives forever
/// because a terminal task has NO later path to re-emit it.) The zombie-start path is exempted while
/// THIS intent is still unsettled, so a worker waiting for its first prompt is never killed early.
pub const INITIAL_PROMPT_RECONCILE_DEADLINE_MS: i64 = 5 * 60_000;

/// Terminal reason for a launch whose worktree preparation never finished (see
/// `WORKTREE_PREPARATION_LIMIT_MS`). The worker session exists but was never prompted.
pub const WORKTREE_PREPARATION_STUCK: &str = "worktree_preparation_stuck";

/// Terminal reason for a running task whose first prompt was never delivered to its session:
/// the initial-prompt effect settled terminal without delivery and the session produced no
/// output. The host or its transport failed, not the model, so no route outcome is recorded.
pub const INITIAL_PROMPT_UNDELIVERED: &str = "initial_prompt_undelivered";

pub const SILENT_HANG_MIN_DURATION_MS: i64 = 5 * 60_000;

pub const PROVIDER_QUOTA_EXHAUSTED: &str = "provider_quota_exhausted";
