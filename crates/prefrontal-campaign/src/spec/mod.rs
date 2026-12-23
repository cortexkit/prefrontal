#[cfg(compile_fail_probe_spec)]
pub mod boundary_probe;
pub mod campaign;
pub mod commands;
pub mod evidence_paths;
pub mod fence;
pub mod gather;
pub mod hydration_enrichment;
pub use runtime::harvest;
pub mod merge_reads;
pub mod panel_carry;
pub mod queries;
pub mod recovery;
pub mod regather;
pub mod runtime;
pub mod seams;
pub mod slice_evidence;
pub mod slice_reports;
pub mod slice_worker_demand;
pub mod spend;
pub mod state;

pub use fence::intersects as slice_fences_intersect;
pub use fence::is_lockfile as slice_fence_is_lockfile;
#[cfg(any(test, feature = "test-support"))]
pub use merge_reads::set_spec_merge_catalog_for_test;
#[cfg(any(test, feature = "test-support"))]
pub use merge_reads::spec_merge_catalog_for_test;
pub use merge_reads::{
    is_spec_aggregator_merge, spec_merge_checkout, spec_merge_declares_repository_reads,
    spec_merge_read_tool_declarations, spec_merge_reads_instruction, spec_merge_tool_surface,
    SPEC_MERGE_CHECKOUT_CONTEXT_KEY, SPEC_MERGE_COMMIT_CONTEXT_KEY,
};
pub use regather::{is_spec_evidence_regather, SPEC_EVIDENCE_REGATHER_SUBJECT};
pub use seams::{SpecCommandSeam, SpecPipelineSeam, SpecQuerySeam, SpecRecoverySeam};
pub use state::{
    check_emission_postcondition, decode_spec_merge_reply_json, emit_section_tool_budget,
    spec_section_byte_budget, Spec, SpecMergeEmissionSnapshot,
};

pub use prefrontal_base::persona::role::contract::spec::emit_section_tool_declaration;

/// The specification domain's demonstrated shared capability.
///
/// Dispatch retry registration needs only the configured delay. Passing this
/// narrow context keeps the state component independent of the composition
/// root, the store, and the residual effect dispatcher.
pub trait SpecCtx {
    fn spec_dispatch_reprobe_delay_ms(&self) -> i64;
}

pub use prefrontal_base::op_error::{
    format_fold_budget_bytes, spec_open_attempt_rows, spec_size_line, SPEC_DRAFT_MAX_BYTES,
    SPEC_REFIRE_RULINGS_SECTION,
};

mod adapters;
