//! Private ownership boundary for gather-context and evidence state.
//!
//! The component owns ephemeral gather registries, evidence preparation, and
//! the named submission commands. The composition root supplies only narrow
//! persistence seams; it cannot borrow registry locks or expose an in-memory
//! evidence store.
//!
//! Active gathers are process-local: a restart discards partial evidence while
//! durable package logs and consult staging rows remain authoritative. This
//! domain therefore owns no scheduled recovery pass or driver.

#[cfg(compile_fail_probe_gather_evidence)]
mod boundary_probe;
mod commands;
pub mod final_output;
mod queries;
pub mod runtime;
mod seams;
pub mod snippet;
mod state;
pub mod validation;

pub use runtime::prepare_consult_evidence_drafts;
pub use seams::{
    prepare_active_evidence, GatherEvidenceConsultSeam, GatherEvidenceEffectsSeam,
    GatherEvidenceStagingAppend,
};
pub use state::{
    ClosedEvidenceGather, ConsultGatherRegistryContext, GatherEvidence,
    GatherEvidenceSubmissionContext, PreparedActiveEvidence,
};

/// Gather/evidence currently requires no direct shared-substrate capability.
///
/// Keeping this trait empty makes that absence explicit: later behavior may add
/// only a demonstrated, named capability instead of receiving `SharedCtx`.
pub trait GatherEvidenceCtx: Send + Sync {}

pub mod service_items;
