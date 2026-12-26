//! Private state boundary for the consult domain.
//!
//! Consult owns process-local consult coordination state. The composition root
//! may invoke named operations on this component, but cannot access its locks
//! or retain a reference to the state they protect.

#[cfg(compile_fail_probe_consult)]
mod boundary_probe;
pub mod budget;
mod commands;
pub mod comparison;
pub(crate) mod drive_diagnostics;
pub mod follow_up;
pub mod follow_up_progress;
pub use runtime::harvest;
pub mod named_paths;
mod named_text;
pub mod panel_seating;
pub mod partition_scope;
mod pause;
pub mod pinned_follow_up;
mod queries;
mod recovery;
pub mod reply_contracts;
pub mod repository_session;
pub mod repository_session_error;
pub mod runtime;
mod seams;
pub mod seat_prompt;
mod send_stop;
mod state;

pub use commands::RECOVERY_INLINE_DRIVE_WAIT;
pub use seams::{ConsultDriveSeam, ConsultQuerySeam, ConsultRecoverySeam};
pub use state::Consult;

/// The consult domain's demonstrated residual-core capabilities.
///
/// Consult retention needs current configuration plus seven bounded durable
/// operations. Each operation is named so consult state cannot recover a
/// general store, a manager reference, or the residual effect dispatcher.
pub trait ConsultCtx {
    fn consult_retention_days(&self) -> Result<(i64, i64), String>;
    fn backfill_terminal_consult_usage(&self) -> Result<(), String>;
    fn prune_raw_consult_attempts(&self, now: i64, raw_attempt_days: i64) -> Result<(), String>;
    fn prune_synthesis_results(&self, now: i64, child_days: i64) -> Result<(), String>;
    fn prune_evidence_staging(&self, now: i64, child_days: i64) -> Result<(), String>;
    fn prune_consult_evidence(&self, now: i64, child_days: i64) -> Result<(), String>;
    fn prune_member_verdicts(&self, now: i64, child_days: i64) -> Result<(), String>;
    fn prune_spec_rounds(&self, now: i64, child_days: i64) -> Result<(), String>;
}

pub mod service_items;

mod adapters;

pub mod query_items;

pub(crate) mod evidence_images;
mod evidence_intake_items;
pub(crate) mod evidence_text;

#[cfg(test)]
mod routing_budget_tests;
#[cfg(test)]
mod structured_output_tests;
