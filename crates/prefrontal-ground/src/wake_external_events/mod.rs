//! Private ownership boundary for wake delivery, schedules, and room posts.
//!
//! The component owns delivery policy, schedule producers, and its bounded
//! recovery driver. The composition root reaches this domain through explicit
//! recovery and registration seams instead of its private state.

#[allow(unexpected_cfgs)]
#[cfg(compile_fail_probe_wake_external_events)]
mod boundary_probe;
mod commands;
mod recovery;
pub mod room_posts;
pub use room_posts::post_thread_chain;
mod runtime;
mod seams;
mod state;
#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub use commands::{
    backfill_peer_full_render_reads, compose_wake_digest, effective_policy_for_agent,
    effective_policy_for_readiness_agent, evaluate_delivery_policy, first_permitted_quiet_instant,
    quiet_window_contains, RenderMode,
};
pub use room_posts::append_inside_system_reminder;
#[allow(unused_imports)]
pub use room_posts::produce_room_posts;
pub use room_posts::render_room_notice_payload;
pub use runtime::{
    wake_external_events_runtime_items, wake_external_events_runtime_methods, WakeProbeFailure,
    WAKE_PROBE_FAILURE_HEALTH_MS,
};
#[allow(unused_imports)]
pub use seams::{WakeExternalEventsCtx, WakeExternalEventsRecoverySeam};
pub use state::WakeExternalEvents;
