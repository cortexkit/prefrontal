//! Consult runtime declarations physically owned by the consult domain.
//!
//! Operations move through `CampaignService`; campaign ports supply the calling
//! runtime view's dependencies.

mod account_pause;
mod admission;
mod attempts;
mod cancel;
mod chair_credit;
mod citation_wait;
mod drive;
mod evidence;
#[path = "harvest.rs"]
pub mod harvest;
mod late_answer;
mod panelist_send;
mod parent_stops;
mod partitions;
mod provider_wall;
mod recovery;
mod report_folder;
mod report_recovery;
mod reporting;
pub(crate) mod review_reseat;
mod seating;

pub use super::state::{CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES, CONSULT_DRIVE_CAP_COOLDOWN_MS};
pub(crate) use account_pause::ACCOUNT_PAUSE_EXCEEDS_DEADLINE;
pub use admission::*;
pub use attempts::*;
#[cfg(any(test, feature = "test-support"))]
pub use cancel::set_before_cancel_hook_for_test;
pub(crate) use chair_credit::{
    attempt_billing_exhausted, billing_exhausted_error, frozen_chair_variant, recovered_chair_pin,
};
pub use drive::*;
pub use evidence::*;
pub use late_answer::write_late_answer;
pub use partitions::*;
pub use recovery::*;
pub use reporting::*;
pub use seating::*;

use crate::campaign::{CampaignPorts, CampaignService};

use crate::campaign::scaffolding::default_rigor_ceiling;
use crate::campaign::scaffolding::terminal_provider_error_code;
use crate::campaign::scaffolding::CancelGraceResolution;
use crate::campaign::scaffolding::DriveFailureClass;
use crate::campaign::scaffolding::EffectiveIqFloorConfig;
use crate::campaign::scaffolding::EffectiveRigorConfig;
use crate::consult::reply_contracts::parse_consult_json;
use crate::consult::reply_contracts::validate_classified_plan;
use crate::consult::reply_contracts::validate_member_verdict;
use crate::consult::reply_contracts::ClassifiedPlan;
use crate::consult::reply_contracts::ClassifiedRoute;
use crate::gather_evidence::final_output::parse_gather_final_output_with_repairs;
use crate::gather_evidence::runtime::collect_reply_objects;
use crate::gather_evidence::runtime::consult_gather_registry_context;
use crate::gather_evidence::runtime::estimate_tokens;
use crate::gather_evidence::runtime::evidence_draft;
use crate::gather_evidence::runtime::evidence_provenance;
use crate::gather_evidence::runtime::git_fact_draft;
use crate::gather_evidence::runtime::ingest_consult_gather_final_output_with;
use crate::gather_evidence::runtime::markdown_section;
use crate::gather_evidence::runtime::mention_resolution_notes;
use crate::gather_evidence::runtime::rebase_deterministic_request_kind;
use crate::gather_evidence::runtime::relation_drafts_from_reply;
use crate::gather_evidence::runtime::render_consult_evidence_package;
use crate::gather_evidence::runtime::seated_panel_package_ceiling;
use crate::gather_evidence::runtime::signature_drafts_from_reply;
use crate::gather_evidence::runtime::spec_gather_retryable_failure;
use crate::gather_evidence::runtime::spec_gather_retryable_runner_error;
use crate::gather_evidence::runtime::spec_gather_runner_error;
use crate::gather_evidence::runtime::structured_reply;
use crate::gather_evidence::snippet::mechanical_omitted_ranges;
use crate::gather_evidence::snippet::read_snippet_from_root_with_metadata;
use crate::gather_evidence::snippet::snippet_token_ceiling;
use crate::gather_evidence::snippet::TRUNCATION_MARKER_PREFIX;
use crate::spec::decode_spec_merge_reply_json;
use crate::spec::runtime::append_request_notes_with_budget;
use crate::spec::runtime::apply_execution_clamps;
use crate::spec::runtime::attempt_flag;
use crate::spec::runtime::caller_named_specific_files;
use crate::spec::runtime::caller_requested_spec;
use crate::spec::runtime::campaign_normative_rulings;
use crate::spec::runtime::draft_reference_from_prompt;
use crate::spec::runtime::evidence_reused_from_prompt;
use crate::spec::runtime::evidence_statuses;
use crate::spec::runtime::frozen_attempt_route_key;
use crate::spec::runtime::is_spec_owner_loop_ask;
use crate::spec::runtime::json_top_level_shape;
use crate::spec::runtime::leaf_slot_attempt;
use crate::spec::runtime::parse_owner_loop_assessment_shape;
use crate::spec::runtime::pending_owner_guidance_rulings;
use crate::spec::runtime::phase_attempts;
use crate::spec::runtime::refired_from_from_prompt;
use crate::spec::runtime::render_spec_lost_detail_report;
use crate::spec::runtime::render_spec_supersession_correction;
use crate::spec::runtime::request_rejection_notes;
use crate::spec::runtime::request_resolution;
use crate::spec::runtime::spec_document_from_draft;
use crate::spec::runtime::spec_document_size_line;
use crate::spec::runtime::spec_merge_chair_supply_correction;
use crate::spec::runtime::spec_merge_reply_continuation_claimed;
use crate::spec::runtime::spec_owner_mint_wait;
use crate::spec::runtime::spec_recommended_sections_note;
use crate::spec::runtime::spec_refire_copies_source_evidence;
use crate::spec::runtime::spec_ruling_application_park_ask_id;
use crate::spec::runtime::spec_ruling_withdrawal_view;
use crate::spec::runtime::spec_supersession_correction_intent;
use crate::spec::runtime::split_route_key;
use crate::spec::runtime::stored_spec_document;
use crate::spec::runtime::strict_request_resolution;
use crate::spec::runtime::subject_fingerprint_suffix;
use crate::spec::runtime::terminal_failure_reason;
use crate::spec::runtime::terminal_failure_result_json;
use crate::spec::runtime::SpecRefireMode;
use crate::spec::runtime::CANCELING_ORPHAN_GRACE_MS;
use crate::spec::runtime::EMPTY_AVAILABLE_MODELS_REASON;
use crate::spec::runtime::SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE;
use crate::spec::runtime::SPEC_CHAIR_SUPPLY_REASK_CODE;
use crate::spec::runtime::SPEC_MINT_ONLY_AGGREGATOR_SUBJECT;
use crate::spec::runtime::SPEC_SLICE_PLAN_REASK_SUBJECT;
use chrono::Utc;
use prefrontal_base::aft_direct::call_aft_tool;
use prefrontal_base::aft_direct::AftDirectError;
use prefrontal_base::athena_render;
use prefrontal_base::board_notices;
use prefrontal_base::clock::now_ms;
use prefrontal_base::llm_runner_consumer::broca_usage_from_value;
use prefrontal_base::llm_runner_consumer::build_send_payload;
use prefrontal_base::llm_runner_consumer::llm_runner_service::truncate_wire_preview;
use prefrontal_base::llm_runner_consumer::LlmRunnerConsumer;
use prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError;
use prefrontal_base::llm_runner_consumer::LlmRunnerLineageRunState;
use prefrontal_base::llm_runner_consumer::LlmRunnerReadSnapshot;
use prefrontal_base::llm_runner_consumer::LlmRunnerStatusSnapshot;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::routing_cooldown::CompletionKind;
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_base::routing_cooldown::RouteCooldownUpdate;
use prefrontal_base::routing_cooldown::RouteSelectInput;
use prefrontal_base::routing_cooldown::RouteSelectPanelInput;
use prefrontal_base::routing_wire::RouteOutcome;
use prefrontal_base::schedule_driver_contract;
use prefrontal_base::schedule_driver_contract::RecoveryRearmSite;
use prefrontal_base::system_reminder::system_reminder;
use prefrontal_base::task_lifecycle::work_launch_items::FINALIZE_RECONCILE_DEADLINE_MS;
use prefrontal_base::task_lifecycle::work_params::req_str;
use prefrontal_base::text_bounds::truncate_utf8_bytes;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskAnswerKind;
use prefrontal_core::ask::types::AskOption;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::ask::types::AskSilencePolicy;
use prefrontal_core::ask::types::AskUrgency;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::ask::types::SilencePolicyMode;
use prefrontal_core::campaign::mint_slice_plan_from_fold_output_with_execution_and_append_only_files;
use prefrontal_core::campaign::missing_spec_draft_sections;
use prefrontal_core::campaign::types::CampaignPhase;
use prefrontal_core::campaign::types::CampaignRecord;
use prefrontal_core::campaign::types::MutationOutcome;
use prefrontal_core::campaign::types::OpenSpecRoundInput;
use prefrontal_core::campaign::types::PromoteSpecClassificationInput;
use prefrontal_core::campaign::types::SpecHoldingReason;
use prefrontal_core::campaign::MintSlicePlanOutcome;
use prefrontal_core::campaign::SpecAggregatorReply;
use prefrontal_core::campaign::SpecMemberReply;
use prefrontal_core::campaign::SLICE_PLAN_ABSENT;
use prefrontal_core::consult::assess_synthesis;
use prefrontal_core::consult::build_failed_partition_assessment;
use prefrontal_core::consult::build_partition_assessment_from_rows;
use prefrontal_core::consult::decide_round;
use prefrontal_core::consult::evidence_record_to_unit;
use prefrontal_core::consult::evidence_source_fingerprint;
use prefrontal_core::consult::lower_requests;
use prefrontal_core::consult::panel_of_one_decision;
use prefrontal_core::consult::payload_digest;
use prefrontal_core::consult::process_verdicts;
use prefrontal_core::consult::types::BasedOnToken;
use prefrontal_core::consult::types::ConsultCasOutcome;
use prefrontal_core::consult::types::ConsultClass;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ConsultRole;
use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::types::CreatePartitionChildInput;
use prefrontal_core::consult::types::EvidenceRequest;
use prefrontal_core::consult::types::EvidenceRequestType;
use prefrontal_core::consult::types::EvidenceStatus;
use prefrontal_core::consult::types::FenceOutcome;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::consult::types::LlmAttemptState;
use prefrontal_core::consult::types::LowerRequestInput;
use prefrontal_core::consult::types::LoweringContext;
use prefrontal_core::consult::types::MemberVerdict;
use prefrontal_core::consult::types::MergeRoundInput;
use prefrontal_core::consult::types::PanelOfOneDecision;
use prefrontal_core::consult::types::PanelRoundInput;
use prefrontal_core::consult::types::PanelRoundRecord;
use prefrontal_core::consult::types::PartitionCreateOutcome;
use prefrontal_core::consult::types::PartitionPromotionOutcome;
use prefrontal_core::consult::types::PrepareLlmAttemptInput;
use prefrontal_core::consult::types::ProbeDisposition;
use prefrontal_core::consult::types::PromotionOutcome;
use prefrontal_core::consult::types::RequestExecutionInput;
use prefrontal_core::consult::types::RequestKind;
use prefrontal_core::consult::types::RequestState;
use prefrontal_core::consult::types::ResolvedRequest;
use prefrontal_core::consult::types::ResolvedRequestKind;
use prefrontal_core::consult::types::RoundDecision;
use prefrontal_core::consult::types::TerminalNotifyIntent;
use prefrontal_core::consult::types::VerdictFence;
use prefrontal_core::consult::types::VerdictStatus;
use prefrontal_core::consult::types::WriteOnceOutcome;
use prefrontal_core::consult::ChildFailureReasonV1;
use prefrontal_core::consult::ConsultPlanView;
use prefrontal_core::consult::LifecyclePhase;
use prefrontal_core::consult::PartitionAssessmentRowsInput;
use prefrontal_core::consult::PartitionPlanningDecision;
use prefrontal_core::consult::PartitionSentinelV1;
use prefrontal_core::consult::SeededPlanEnvelope;
use prefrontal_core::consult::DEFAULT_MAX_PARTITIONS;
use prefrontal_core::consult::MAX_READ_HARD_LINE_CEILING;
use prefrontal_core::evidence::render::render_member_view_parts_with_root;
use prefrontal_core::evidence::render::render_member_view_parts_with_root_and_provenance;
use prefrontal_core::evidence::render::render_package_header_with_root;
use prefrontal_core::evidence::render::render_package_header_with_root_and_provenance;
use prefrontal_core::evidence::types::EvidencePayload;
use prefrontal_core::evidence::types::EvidenceSource;
use prefrontal_core::evidence::types::EvidenceUnit;
use prefrontal_core::evidence::types::EvidenceUnitDraft;
use prefrontal_core::evidence::types::SnippetEvidence;
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::failure_detail::render_failure_fields as render_failure_value;
use prefrontal_core::manager::rate_limit::capture_rate_limit_signal;
use prefrontal_core::manager::rate_limit::CapturedRateLimitSignal;
use prefrontal_core::manager::rate_limit::ProviderWallClass;
use prefrontal_core::manager::rate_limit::RateLimitKind;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT;
use prefrontal_process::Command;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chrono::TimeZone;
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::{ConsultStore, SpecValidationStore};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::store::ManagerTaskStore;

use crate::consult::repository_session;
use crate::gather_evidence::service_items::{gather_wire_session, lineage_usage};
use crate::spec::panel_carry::member_slot_index as member_slot;
use prefrontal_base::llm_runner_consumer::service_items::{
    account_scoped_limit_in, capacity_from_route_key, latest_assistant_reply,
    latest_assistant_text, llm_runner_error_value, rate_limit_error_sources, route_metadata_json,
    selected_model_json, structured_rate_limit_signal, AssistantReply,
};

use crate::campaign::OwnedCampaignCx;

use super::query_items::{
    attempt_error_code, attempt_model_value, camelize_json_keys, compact_claim_ref,
    compact_member_ref, parse_page_params, parse_retention_days, parsed_json, pretty_json,
    recommendation_entry_text, stored_attempt_usage, token_usage_rollup,
    token_usage_rollup_from_summary, wire_plan_value,
};

pub use crate::consult::service_items::consult_attempt_session_bind;
use crate::consult::service_items::consult_gather_session_root;
use crate::consult::service_items::consult_route_identity;
use crate::consult::service_items::is_consult_owned_clarification_ask;

pub use crate::consult::service_items::{
    ConsultProbeScript, EvidenceIncludeRecord, EvidenceSelection, ForeignEvidenceSource,
    FrozenEvidenceInclude, NamedPathCandidate, PreparedEvidenceSnapshot,
};

#[cfg(any(test, feature = "test-support"))]
pub use super::evidence_intake_items::freeze_evidence_includes;
pub use super::evidence_intake_items::{
    enforce_evidence_include_total, evidence_include_display, evidence_include_groups,
    evidence_intake_error, evidence_range_path, evidence_range_suffix, follow_up_path,
    freeze_evidence_includes_at, freeze_origin_follow_up, include_follow_up_origin,
    include_repo_relative, included_evidence_line, mention_note, normalize_evidence_ranges,
    package_ceiling_estimate, parse_evidence_includes, pinned_include_groups,
    refuse_include_that_froze_nothing, refuse_unplaced_includes, requested_include_matches,
    resolve_include_target, skipped_evidence_include, stored_package_ceiling_estimates,
    tracked_include_kind, IncludeTarget, ATHENA_EVIDENCE_INCLUDE_LIMIT, SIZE_REFUSAL_FULL_LIST,
    SIZE_REFUSAL_LISTED,
};
pub(crate) use super::evidence_intake_items::{
    freeze_evidence_includes_with_images, refuse_include_over_limit,
};

#[cfg(test)]
mod package_shortfall_reason_tests {
    use super::package_shortfall_reason;
    use serde_json::json;

    #[test]
    fn names_routing_message_and_largest_short_seat_budget() {
        // The object form routing sends today; a bare code was all core printed.
        let shortfall = json!({"code":"package_unmeetable","detail":{
            "message":"2 of 3 seats can read a 68470-token package.",
            "package_tokens":68470,
            "causes":[
                {"route":"cerebras/qwen","reason":"package_too_large","detail":{"budget_tokens":25000}},
                {"route":"cerebras/oss","reason":"package_too_large","detail":{"budget_tokens":31497}},
                {"route":"kimi","reason":"quota","detail":{"budget_tokens":900000}}]}});
        assert_eq!(
            package_shortfall_reason(&shortfall),
            "2 of 3 seats can read a 68470-token package. The largest seat that fell short reads up to 31497 tokens"
        );
        assert_eq!(
            package_shortfall_reason(&json!({"code":"package_unmeetable","detail":"Too big."})),
            "Too big"
        );
        assert_eq!(
            package_shortfall_reason(&json!({"code":"package_unmeetable"})),
            "package_unmeetable"
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static CONSULT_SCRIPTED_SENDS: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
    static CONSULT_SCRIPTED_SEND_TRIPWIRE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static UNKNOWN_CONSULT_READS: std::cell::RefCell<Vec<(String, String)>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Failed attempt writes reported on this thread, as (attempt id, write name), so a
    /// test can see that a write failure was reported rather than discarded.
    static FAILED_ATTEMPT_WRITES: std::cell::RefCell<Vec<(String, String)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}
