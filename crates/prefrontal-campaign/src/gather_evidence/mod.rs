//! Reading, checking and packaging the evidence that a gather's final answer points to.
//!
//! A gather writes nothing while it runs. The harvest of its final answer reads each
//! cited source, checks it, and stages it with the consult attempt.

pub mod final_output;
pub mod runtime;
pub mod snippet;
mod state;
pub mod validation;

pub use runtime::prepare_consult_evidence_drafts;
pub use state::ConsultGatherRegistryContext;

pub mod service_items;
