pub mod assessment;
pub mod budget;
pub mod evidence;
pub mod matrix;
pub mod package_ceiling;
pub mod plan_view;
pub mod recovery;
pub mod requests;
pub mod scope_inventory;
pub mod seating;
pub mod splitter;
pub mod store;
pub mod transitions;
pub mod types;

pub use assessment::*;
pub use budget::{fold_ordered_candidates, BudgetFoldOutcome};
pub use evidence::{
    canonical_json_bytes, evidence_record_to_unit, evidence_source_fingerprint, payload_digest,
};
pub use matrix::{
    agreement_matrix, assess_synthesis, disagreement_ratio, flag_stale_basis, ingest_verdicts,
    panel_of_one_decision, process_verdicts,
};
pub use package_ceiling::{
    panel_rows_package_ceiling, roster_package_ceiling, seat_package_ceiling, PackageCeiling,
};
pub use plan_view::{ConsultPlanView, SeededPlanEnvelope};
pub use recovery::{run_consult_recovery, ConsultInflight, ConsultRecoveryDriver};
pub use requests::{
    arbitrate_requests, decide_round, lower_requests, rebase_request_path_for_gather,
    stamp_forced_final, MAX_CARRIES, MAX_READ_HARD_LINE_CEILING, MAX_REQUESTS_PER_MEMBER,
};
pub use scope_inventory::{
    build_splitter_input_for_git_range, build_splitter_input_for_named_files,
    build_splitter_input_from_files, no_scope_named_decision, NamedScopeFile,
    DEFAULT_MAX_FILES_PER_PARTITION, DEFAULT_MAX_PARTITIONS, DEFAULT_PARTITION_THRESHOLD,
};
pub use seating::panel_seating;
pub use splitter::*;
pub use store::{ConsultStore, ConsultStoreError, ConsultStoreResult, SpecValidationStore};
pub use transitions::{
    consult_transition, legal_role_transition, legal_transition, llm_attempt_transition,
    AttemptTransition, AttemptTrigger, ConsultTransition, KindTransition, LifecyclePhase,
    TransitionContext,
};
pub use types::*;
