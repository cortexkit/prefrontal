//! Specification runtime declarations physically owned by the SPEC domain.
//!
//! Operations move through `CampaignService`; campaign ports supply the calling
//! runtime view's dependencies.

mod aggregator_admission;
mod dispatch;
mod draft_validation;
#[path = "harvest.rs"]
pub mod harvest;
mod merge;
mod mint;
mod open_questions;
mod owner_loop;
mod partial;
mod plan_carry;
mod refire;
mod refire_ledger;
mod refire_ruling_ids;
mod rounds;
mod ruling_application;
mod settlement;
mod slice_plan_rulings;
mod wall_roster;

pub use dispatch::*;
pub use draft_validation::*;
pub use merge::*;
pub use mint::*;
pub use open_questions::*;
pub use owner_loop::*;
pub use refire::*;
pub use rounds::*;
pub use ruling_application::*;
pub use settlement::*;

use crate::campaign::{CampaignPorts, CampaignService};

use crate::campaign::scaffolding::atomic_write;
use crate::campaign::scaffolding::campaign_dispatch_deferred_log;
use crate::campaign::scaffolding::existing_crate_directories;
use crate::campaign::scaffolding::is_deterministic_dispatch_refusal;
use crate::campaign::scaffolding::launch_deferral_from_reply;
use crate::campaign::scaffolding::resolve_campaign_integration_ref;
use crate::campaign::scaffolding::sha256_bytes;
use crate::campaign::scaffolding::slice_ordinal;
use crate::campaign::scaffolding::spec_epic_title;
use crate::campaign::scaffolding::spec_slice_plan_execution;
use crate::campaign::scaffolding::spec_status_phase_token;
use crate::campaign::scaffolding::validate_campaign_integration_ref;
use crate::campaign::scaffolding::DriveFailureClass;
use crate::campaign::scaffolding::LaunchDeferral;
use crate::campaign::scaffolding::DISPATCH_DETERMINISTIC_REFUSAL_STRIKE_CAP;
use crate::consult::reply_contracts::parse_consult_json;
use crate::consult::reply_contracts::ClassifiedPanelSpec;
use crate::consult::reply_contracts::ClassifiedPlan;
use crate::consult::reply_contracts::ClassifiedRoute;
use crate::consult::reply_contracts::ClassifiedSpec;
use crate::consult::runtime::admitted_capacity_key;
use crate::consult::runtime::attempt_write_applied;
use crate::consult::runtime::caller_context_prompt;
use crate::consult::runtime::classify_drive_failure_for_kind;
use crate::consult::runtime::consult_active_turn_marker;
use crate::consult::runtime::consult_attempt_id;
use crate::consult::runtime::consult_request_prose;
use crate::consult::runtime::consult_synthesizer_pin;
use crate::consult::runtime::consult_used_routes;
use crate::consult::runtime::default_task_output_directory;
use crate::consult::runtime::executed_plan;
use crate::consult::runtime::output_exhaustion_allows_step_down;
use crate::consult::runtime::package_replacement_text;
use crate::consult::runtime::panel_seating_from_snapshot_round;
use crate::consult::runtime::requested_plan;
use crate::consult::runtime::short_consult_id;
use crate::consult::runtime::synthesizer_pin_from_config;
use crate::consult::runtime::synthesizer_pin_from_selection_policy;
use crate::consult::runtime::synthesizer_pinned_route;
use crate::consult::runtime::AthenaConsultParams;
use crate::consult::runtime::InheritedEvidencePin;
use crate::consult::runtime::PanelSeatingSummary;
use crate::gather_evidence::final_output::parse_gather_final_output_with_repairs;
use crate::gather_evidence::runtime::append_evidence_drift_context;
use crate::gather_evidence::runtime::consult_gather_context_json;
use crate::gather_evidence::runtime::consult_gather_registry_context;
use crate::gather_evidence::runtime::estimate_tokens;
use crate::gather_evidence::runtime::evidence_drift_context;
use crate::gather_evidence::runtime::gather_allowed_source_tools;
use crate::gather_evidence::runtime::git_head_for_directory;
use crate::gather_evidence::runtime::ingest_merged_gather_final_output_with;
use crate::gather_evidence::runtime::render_consult_evidence_package;
use crate::gather_evidence::runtime::short_evidence_sha;
use crate::gather_evidence::runtime::EvidenceDriftContext;
use crate::gather_evidence::ConsultGatherRegistryContext;
use crate::spec::check_emission_postcondition;
use crate::spec::decode_spec_merge_reply_json;
use crate::spec::emit_section_tool_budget;
use crate::spec::emit_section_tool_declaration;
use crate::spec::format_fold_budget_bytes;
use crate::spec::slice_evidence::is_ruling_section;
use crate::spec::slice_evidence::spec_section_key;
use crate::spec::spec_merge_read_tool_declarations;
use crate::spec::spec_merge_reads_instruction;
use crate::spec::spec_merge_tool_surface;
use crate::spec::spec_section_byte_budget;
use crate::spec::spec_size_line;
use crate::spec::SpecMergeEmissionSnapshot;
use crate::spec::SPEC_DRAFT_MAX_BYTES;
use crate::spec::SPEC_MERGE_CHECKOUT_CONTEXT_KEY;
use crate::spec::SPEC_MERGE_COMMIT_CONTEXT_KEY;
use crate::spec::SPEC_REFIRE_RULINGS_SECTION;
use prefrontal_base::board_notices;
use prefrontal_base::clock::now_ms;
use prefrontal_base::heap_future::heap_future;
use prefrontal_base::llm_runner_consumer::provider_message::spec_merge_last_attempt_error;
use prefrontal_base::llm_runner_consumer::LlmRunnerConsumer;
use prefrontal_base::llm_runner_consumer::LlmRunnerLineageRunState;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::routing_cooldown::CompletionKind;
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_base::routing_cooldown::RouteSelectInput;
use prefrontal_base::schedule_driver_contract;
use prefrontal_base::schedule_driver_contract::RecoveryRearmSite;
use prefrontal_base::system_reminder::system_reminder;
use prefrontal_base::task_lifecycle::work_delivery_items::environment_fault_reason;
use prefrontal_base::task_lifecycle::work_delivery_items::HostStatusProbe;
use prefrontal_base::task_lifecycle::work_delivery_items::PromptGuard;
use prefrontal_base::task_lifecycle::work_launch_items::FINALIZE_RECONCILE_DEADLINE_MS;
use prefrontal_base::task_lifecycle::work_params::opt_str;
use prefrontal_base::task_lifecycle::work_prompt_items::is_terminal_state_token;
use prefrontal_base::task_lifecycle::work_prompt_items::task_states_terminal_bad;
use prefrontal_base::text_bounds::truncate_utf8_bytes;
use prefrontal_base::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskAnswerKind;
use prefrontal_core::ask::types::AskOption;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::ask::types::AskSilencePolicy;
use prefrontal_core::ask::types::AskUrgency;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::ask::types::SilencePolicyMode;
use prefrontal_core::campaign::assess_normative_ruling_citations;
use prefrontal_core::campaign::blocking_ticketed_sections;
use prefrontal_core::campaign::cluster_blocking_findings;
use prefrontal_core::campaign::format_spec_draft_shape_refusal;
use prefrontal_core::campaign::mechanical_trigger;
use prefrontal_core::campaign::mint_slice_plan_from_fold_output_with_execution_and_append_only_files;
use prefrontal_core::campaign::missing_spec_draft_sections;
use prefrontal_core::campaign::normative_ruling_cited_sections;
use prefrontal_core::campaign::slice_plan_absent_recovery;
use prefrontal_core::campaign::spec_draft_shape_violations;
use prefrontal_core::campaign::types::CampaignFence;
use prefrontal_core::campaign::types::CampaignPhase;
use prefrontal_core::campaign::types::CampaignRecord;
use prefrontal_core::campaign::types::EnterSpecMergeInput;
use prefrontal_core::campaign::types::MutationOutcome;
use prefrontal_core::campaign::types::ParkSpecMintPendingInput;
use prefrontal_core::campaign::types::ParkSpecRoundsInput;
use prefrontal_core::campaign::types::RecordClarificationAnswerInput;
use prefrontal_core::campaign::types::RecordClarificationAssumptionInput;
use prefrontal_core::campaign::types::RecordSpecRoundInput;
use prefrontal_core::campaign::types::SettleSpecMintOnlyAggregatorInput;
use prefrontal_core::campaign::types::SpecHoldingReason;
use prefrontal_core::campaign::types::SpecRoundRecord;
use prefrontal_core::campaign::validate_assessment;
use prefrontal_core::campaign::validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files;
use prefrontal_core::campaign::validate_slice_plan_with_execution_and_append_only_files;
use prefrontal_core::campaign::AssessmentValidation;
use prefrontal_core::campaign::ConvergenceAssessment;
use prefrontal_core::campaign::FenceSpecMismatch;
use prefrontal_core::campaign::MechanicalTrigger;
use prefrontal_core::campaign::MintSlicePlanOutcome;
use prefrontal_core::campaign::RoundFinding;
use prefrontal_core::campaign::RoundLedger;
use prefrontal_core::campaign::SlicePlanAbsent;
use prefrontal_core::campaign::SlicePlanAbsentRecovery;
use prefrontal_core::campaign::SlicePlanRejected;
use prefrontal_core::campaign::SlicePlanRejectionClass;
use prefrontal_core::campaign::SpecAggregatorReply;
use prefrontal_core::campaign::SpecDocument;
use prefrontal_core::campaign::SpecFinding;
use prefrontal_core::campaign::SpecFindingCategory;
use prefrontal_core::campaign::SpecMemberReply;
use prefrontal_core::campaign::SpecMintPolicy;
use prefrontal_core::campaign::SpecNormativeRuling;
use prefrontal_core::campaign::SpecPlanCaps;
use prefrontal_core::campaign::SpecPlanValidation;
use prefrontal_core::campaign::SpecRulingSectionCitation;
use prefrontal_core::campaign::SpecShrinkSuppression;
use prefrontal_core::campaign::SpecSlicePlan;
use prefrontal_core::campaign::Verdict;
use prefrontal_core::campaign::SLICE_PLAN_ABSENT;
use prefrontal_core::campaign::SPEC_AGGREGATOR_REPLY_SCHEMA_V1;
use prefrontal_core::campaign::SPEC_DRAFT_RECOMMENDED_SECTIONS;
use prefrontal_core::campaign::SPEC_DRAFT_REQUIRED_SECTIONS;
use prefrontal_core::campaign::SPEC_DRAFT_ROUNDS_CAP_MAX;
use prefrontal_core::campaign::SPEC_DRAFT_ROUNDS_CAP_MIN;
use prefrontal_core::campaign::SPEC_FINDING_CATEGORIES;
use prefrontal_core::campaign::SPEC_MEMBER_REPLY_SCHEMA_V1;
use prefrontal_core::consult::evidence_record_to_unit;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::types::EvidenceRequest;
use prefrontal_core::consult::types::EvidenceRequestType;
use prefrontal_core::consult::types::EvidenceStatus;
use prefrontal_core::consult::types::FenceOutcome;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::consult::types::LlmAttemptState;
use prefrontal_core::consult::types::PanelRoundInput;
use prefrontal_core::consult::types::PanelRoundRecord;
use prefrontal_core::consult::types::RequestResolution;
use prefrontal_core::consult::types::SpecDraftSnapshot;
use prefrontal_core::consult::types::SpecValidationRecord;
use prefrontal_core::consult::types::TerminalNotifyIntent;
use prefrontal_core::consult::types::WriteOnceOutcome;
use prefrontal_core::consult::LifecyclePhase;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::failure_detail::render_failure_detail;
use prefrontal_core::failure_detail::render_failure_fields as render_failure_value;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::work_graph::types::dispatch_intent_id_for_rearm;
use prefrontal_core::work_graph::types::dispatch_task_id;
use prefrontal_core::work_graph::types::ClaimDispatchSuccessorInput;
use prefrontal_core::work_graph::types::DispatchFailureOutcome;
use prefrontal_core::work_graph::types::DispatchIntentState;
use prefrontal_core::work_graph::types::MintGraphInput;
use prefrontal_core::work_graph::types::MintSliceInput;
use prefrontal_core::work_graph::types::RigorLevel;
use prefrontal_core::work_graph::types::SettleWorkItemInput;
use prefrontal_core::work_graph::types::WorkDispatchIntent;
use prefrontal_core::work_graph::types::WorkEpicFailure;
use prefrontal_core::work_graph::types::ENVIRONMENT_FAULT_REPROBE_MS;
use prefrontal_core::work_graph::types::MAX_DISPATCH_ATTEMPTS;
use prefrontal_core::work_graph::types::SPEC_SLICE_WORKER_IQ;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::CampaignDeliveryRejectionOutcome;
use prefrontal_core_store::InsertSpecDecisionInput;
use prefrontal_core_store::SpecDecisionKind;
use prefrontal_core_store::SpecDecisionRecord;
use prefrontal_core_store::SpecDecisionVerdict;
use prefrontal_core_store::SpecMergeEmissionError;
use prefrontal_core_store::SpecRulingApplicationSettle;
use prefrontal_core_store::SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX;
use prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;

fn spec_report_path(folder: &Path, id: &str, name: &str) -> PathBuf {
    if folder == default_task_output_directory() {
        folder.join(format!("consult-{id}-{name}"))
    } else {
        folder.join(format!("consult-{id}")).join(name)
    }
}

fn spec_report_path_for_read(folder: &Path, id: &str, name: &str) -> PathBuf {
    let path = spec_report_path(folder, id, name);
    // Fall back only if the checked path is missing, not if it is unreadable.
    if !path.try_exists().unwrap_or(true) {
        let private = spec_report_path(&default_task_output_directory(), id, name);
        if private.try_exists().unwrap_or(true) {
            return private;
        }
    }
    path
}
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::{ConsultStore, SpecValidationStore};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::work_graph::store::WorkGraphStore;

use crate::consult::query_items::attempt_error_code;
use crate::consult::service_items::{consult_route_identity, EvidenceIncludeRecord};
use prefrontal_base::llm_runner_consumer::service_items::{
    capacity_from_route_key, mint_uuid_like, route_metadata_json, transcript_lookup_session,
};

use crate::campaign::OwnedCampaignCx;

use prefrontal_base::llm_runner_consumer::service_items::llm_runner_error_value;

/// Reachability through the plan's own edges, excluding any fence waits.
struct PlanSliceOrder(HashSet<(usize, usize)>);

impl PlanSliceOrder {
    fn from_edges(edges: impl IntoIterator<Item = (usize, usize)>) -> Self {
        let mut predecessors = HashMap::<usize, Vec<usize>>::new();
        for (from, to) in edges {
            predecessors.entry(to).or_default().push(from);
        }
        let mut reachable = HashSet::new();
        for (&to, direct) in &predecessors {
            let mut pending = direct.clone();
            while let Some(from) = pending.pop() {
                if reachable.insert((from, to)) {
                    if let Some(ancestors) = predecessors.get(&from) {
                        pending.extend(ancestors);
                    }
                }
            }
        }
        Self(reachable)
    }

    fn orders(&self, left: usize, right: usize) -> bool {
        self.0.contains(&(left, right)) || self.0.contains(&(right, left))
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Interleave a competing pass after the durable check read, so the newer
    /// ask can appear before cleanup without relying on thread timing.
    pub static SPEC_DISPATCH_CHECK_AFTER_CURRENT_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// The `session.send` requests scripted tests would have sent for reply
    /// continuations, as (session, request) pairs.
    static SPEC_MERGE_REPLY_CONTINUATION_SENDS: std::cell::RefCell<Vec<(String, Value)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static SPEC_RULING_ACCEPT_REFUSALS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
mod plain_section_replace_tests {
    use super::*;

    #[test]
    fn quoted_path_patterns_do_not_become_partial_or_wildcard_citations() {
        for path in [
            ".cortexkit/internal-docs/release-notes-<version>.md",
            ".cortexkit/internal-docs/release-notes-{version}.md",
            "crates/<crate>/src/lib.rs",
        ] {
            let text = format!("Use `{path}` as a naming pattern. Check `src/real.rs`.");
            assert_eq!(
                folded_spec_path_citations(&text).unwrap(),
                BTreeSet::from(["src/real.rs".to_string()]),
                "{path}"
            );
        }
        // A glob stands for files that exist, so the fence checks keep reading it
        // even inside backticks; only a named placeholder is skipped.
        for path in ["src/**", ".github/workflows/*", "src/lib?.rs"] {
            let text = format!("Edit `{path}`. Check `src/real.rs`.");
            assert_ne!(
                folded_spec_path_citations(&text).ok(),
                Some(BTreeSet::from(["src/real.rs".to_string()])),
                "{path}"
            );
        }
    }

    fn document_with(sections: &[(&str, &str)], rulings: &str) -> SpecDocument {
        let mut bodies = sections
            .iter()
            .map(|(section, body)| (section.to_string(), body.to_string()))
            .collect::<BTreeMap<_, _>>();
        bodies.insert(SPEC_REFIRE_RULINGS_SECTION.to_string(), rulings.to_string());
        SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: bodies,
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        }
    }

    fn span_ruling(old: &str, new: &str, occurrence: Option<usize>) -> String {
        let mut payload = json!({"section": "intent", "old": old, "new": new});
        if let Some(occurrence) = occurrence {
            payload["occurrence"] = json!(occurrence);
        }
        format!("```replace-span\n{payload}\n```")
    }

    fn historical_edit_counts(text: &str) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for item in spec_ruling_items(text) {
            for edit in spec_ruling_edit_spans(&item).unwrap().0 {
                *counts.entry(edit.identity).or_default() += 1;
            }
        }
        counts
    }

    #[test]
    fn refire_historical_edit_filter_preserves_multiplicity_and_fresh_text() {
        let append = "```append-section\n{\"section\":\"intent\",\"text\":\"A\"}\n```";
        let fresh = "```append-section\n{\"section\":\"intent\",\"text\":\"B\"}\n```";
        let history = format!("{append}\n{append}");
        let item = SpecRulingItem {
            id: SPEC_UNLABELLED_GUIDANCE_ID.into(),
            text: format!("{history}\n{append}\n{fresh}\nKeep this guidance."),
        };
        let (pending, has_fresh_edits) =
            spec_ruling_without_historical_edits(&item, &mut historical_edit_counts(&history));
        let pending = pending.unwrap();
        assert!(has_fresh_edits);
        assert_eq!(pending.matches(append).count(), 1);
        assert_eq!(pending.matches(fresh).count(), 1);
        assert!(pending.contains("Keep this guidance."));
        let document = document_with(&[("intent", "Original.")], &pending);
        assert_eq!(
            spec_ruling_plan(&document)
                .unwrap()
                .apply(&document)
                .sections["intent"],
            "Original.\n\nA\n\nB"
        );
    }

    #[test]
    fn refire_historical_edit_identity_includes_every_payload_field() {
        let original = span_ruling("old", "new", Some(1));
        for fresh in [
            span_ruling("different old", "new", Some(1)),
            span_ruling("old", "different new", Some(1)),
            span_ruling("old", "new", None),
            span_ruling("old", "new", Some(2)),
            "```replace-span\n{\"section\":\"constraints\",\"old\":\"old\",\"new\":\"new\",\"occurrence\":1}\n```".to_string(),
            "```append-section\n{\"section\":\"intent\",\"text\":\"new\"}\n```".to_string(),
            "```replace-section\n{\"section\":\"intent\",\"text\":\"new\"}\n```".to_string(),
        ] {
            let item = SpecRulingItem { id: SPEC_UNLABELLED_GUIDANCE_ID.into(), text: fresh.clone() };
            let (pending, has_fresh_edits) = spec_ruling_without_historical_edits(&item, &mut historical_edit_counts(&original));
            assert_eq!(pending.as_deref(), Some(fresh.as_str()));
            assert!(has_fresh_edits, "{fresh}");
        }
    }

    #[test]
    fn refire_historical_edit_filter_recognizes_plain_mechanical_forms() {
        for (historical, fresh) in [
            (
                "### R1. Old title\nAppend to intent: Added text.".to_string(),
                "### R2. New title\nAdd to intent: Added text.".to_string(),
            ),
            (
                span_ruling("old", "new", Some(2)),
                "Replace in intent (occurrence 2): `old` with `new`".to_string(),
            ),
            (
                "Replace in intent: `old` with `new`".to_string(),
                span_ruling("old", "new", None),
            ),
        ] {
            let items = spec_ruling_items(&fresh);
            assert_eq!(items.len(), 1);
            let (pending, has_fresh_edits) = spec_ruling_without_historical_edits(
                &items[0],
                &mut historical_edit_counts(&historical),
            );
            assert_eq!(pending, None, "{fresh}");
            assert!(!has_fresh_edits, "{fresh}");
        }
    }

    #[test]
    fn refire_citation_scan_skips_each_removed_span() {
        let ruling = format!("R1. Correct paths\n{}\n{}\n\nR2. Replace in intent (occurrence 2): `` `.cortexkit/*` `` with `` `.cortexkit/internal-docs/` ``",
            span_ruling("`src/*`", "`src/one.rs`", None),
            span_ruling("`crates/*`", "`crates/one.rs`", None));
        assert_eq!(
            spec_refire_rulings_citation_refusal(&spec_ruling_items(&ruling)),
            None
        );
    }

    #[test]
    fn refire_citation_scan_keeps_replacement_bodies_and_other_prose() {
        for ruling in [
            span_ruling("`src/*`", "`src/*`", None),
            "Replace in intent: `src/*` with `src/*`".to_string(),
            "```append-section\n{\"section\":\"intent\",\"text\":\"src/*\"}\n```".to_string(),
            "```replace-section\n{\"section\":\"intent\",\"text\":\"src/*\"}\n```".to_string(),
            format!(
                "R1. Correct `src/*`\n{}",
                span_ruling("`src/*`", "`src/one.rs`", None)
            ),
            format!(
                "{}\nKeep `src/*`.",
                span_ruling("`src/*`", "`src/one.rs`", None)
            ),
            "### R1. Correct `src/*`\nReplace in intent: `src/*` with `src/one.rs`".to_string(),
        ] {
            let refusal = spec_refire_rulings_citation_refusal(&spec_ruling_items(&ruling))
                .expect("citations outside removed spans must still refuse");
            assert!(
                refusal.contains("citation_is_directory"),
                "{ruling}: {refusal}"
            );
            assert!(refusal.contains("src/*"), "{ruling}: {refusal}");
        }
    }

    #[test]
    fn refire_citation_scan_normalizes_fenced_replacement_bodies() {
        let old = "Read `src/legacy/**`.";
        let new = "Résumé\r\nFence `src/a/**` and `src/b/**`.\r\nRun `ls src/examples/**`.";
        let expected = "Résumé\r\nFence `src/a/` and `src/b/`.\r\nRun `ls src/examples/**`.";
        let payload = json!({"section": "intent", "text": new});
        for ruling in [
            format!("```replace-section\n{payload}\n```"),
            span_ruling(old, new, None),
        ] {
            let items = spec_ruling_items(&ruling);
            assert_eq!(spec_refire_rulings_citation_refusal(&items), None);
            let document = document_with(&[("intent", old)], &ruling);
            let plan = spec_ruling_plan(&document).unwrap();
            assert_eq!(plan.apply(&document).sections["intent"], expected);
        }
    }

    #[test]
    fn refire_citation_scan_keeps_malformed_replacements() {
        for ruling in [
            "```replace-span\n{\"section\":\"intent\",\"old\":\"src/*\",\"new\":}\n```",
            "```replace-span\n{\"section\":\"intent\",\"old\":\"src/*\",\"new\":\"safe\",\"extra\":true}\n```",
            "```replace-span\n{\"section\":\"intent\",\"old\":\"src/*\",\"new\":\"safe\",\"occurrence\":0}\n```",
            "```replace-span\n{\"section\":\"intent\",\"old\":\"src/*\",\"new\":\"safe\"}",
            "Replace in intent: `src/*` with `safe` trailing prose",
            "Replace in intent: `src/*` with `unclosed",
        ] {
            assert!(spec_refire_rulings_citation_refusal(&spec_ruling_items(ruling)).is_some(), "{ruling}");
        }
    }

    #[test]
    fn replace_span_applies_once_without_model_guidance() {
        let document = document_with(
            &[("intent", "Ship A. Ship B.")],
            &span_ruling("Ship A.", "Ship C.", None),
        );
        let plan = spec_ruling_plan(&document).unwrap();
        assert_eq!(plan.apply(&document).sections["intent"], "Ship C. Ship B.");
        assert!(plan.ordinary.is_empty());
        assert_eq!(
            plan.dispositions
                .values()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["replaced"]
        );
    }

    #[test]
    fn replace_span_refuses_zero_and_ambiguous_matches_naming_the_count() {
        for (body, count) in [("Ship B.", 0), ("Ship A. Ship A.", 2)] {
            let document = document_with(
                &[("intent", body)],
                &span_ruling("Ship A.", "Ship C.", None),
            );
            let error = spec_ruling_plan(&document)
                .err()
                .expect("a missing or ambiguous span must refuse");
            assert_eq!(error.code, "replace_section_occurrence");
            assert!(
                error.message.contains(&format!("{count} time(s)")),
                "{}",
                error.message
            );
            assert_eq!(document.sections["intent"], body);
        }
    }

    #[test]
    fn replace_span_honours_occurrence_and_rejects_invalid_selectors() {
        let document = document_with(
            &[("intent", "Ship A. Ship A.")],
            &span_ruling("Ship A.", "Ship C.", Some(2)),
        );
        assert_eq!(
            spec_ruling_plan(&document)
                .unwrap()
                .apply(&document)
                .sections["intent"],
            "Ship A. Ship C."
        );
        let document = document_with(
            &[("intent", "Ship A. Ship A.")],
            &span_ruling("Ship A.", "Ship C.", Some(3)),
        );
        let error = spec_ruling_plan(&document).err().unwrap();
        assert_eq!(error.code, "replace_section_occurrence");
        assert!(error.message.contains("2 time(s)"), "{}", error.message);
        for (old, occurrence) in [("Ship A.", Some(0)), ("", None)] {
            let document = document_with(
                &[("intent", "Ship A.")],
                &span_ruling(old, "Ship C.", occurrence),
            );
            let error = spec_ruling_plan(&document).err().unwrap();
            assert!(
                error.message.contains("replace_span_format guard"),
                "{}",
                error.message
            );
        }
    }

    #[test]
    fn replace_span_preserves_backticks_newlines_and_utf8_in_json() {
        let old = "Use `α` and ``β``.\n```rust\nlet x = 4;\n```\n";
        let new = "  Use `γ`.\nR2. Literal line, not a ruling.\n\n  ";
        let document = document_with(
            &[("intent", &format!("Before\n{old}After"))],
            &span_ruling(old, new, None),
        );
        let plan = spec_ruling_plan(&document).unwrap();
        assert_eq!(
            plan.apply(&document).sections["intent"].as_bytes(),
            format!("Before\n{new}After").as_bytes()
        );
        assert!(plan.ordinary.is_empty());
    }

    #[test]
    fn replace_span_and_section_fences_run_in_ruling_order() {
        let rulings = format!("R1. Ordered edits\n```replace-section\n{{\"section\":\"intent\",\"text\":\"A\"}}\n```\n```append-section\n{{\"section\":\"intent\",\"text\":\"B\"}}\n```\n{}\n\nR2. Replace in intent: `C` with `D`", span_ruling("A\n\nB", "C", None));
        let document = document_with(&[("intent", "Original.")], &rulings);
        let plan = spec_ruling_plan(&document).unwrap();
        assert_eq!(plan.apply(&document).sections["intent"], "D");
        assert!(plan.ordinary.is_empty());
    }

    #[test]
    fn replace_span_keeps_prior_section_authority_and_has_stable_json_identity() {
        let full =
            "R1. Whole section\n```replace-section\n{\"section\":\"intent\",\"text\":\"A\"}\n```";
        let span = span_ruling("A", "B", None);
        let sources = fold_refire_ruling_sources(vec![
            ("old".into(), full.into()),
            ("new".into(), span.clone()),
        ]);
        assert_eq!(sources.len(), 2);
        let document = document_with(
            &[("intent", "Original.")],
            &sources
                .into_iter()
                .map(|(_, body)| body)
                .collect::<Vec<_>>()
                .join("\n\n"),
        );
        assert_eq!(
            spec_ruling_plan(&document)
                .unwrap()
                .apply(&document)
                .sections["intent"],
            "B"
        );
        let titled = SpecRulingItem {
            id: "R2".into(),
            text: format!("R2. Span edit\n{span}"),
        };
        let reformatted = SpecRulingItem {
            id: "other".into(),
            text:
                "```replace-span\n{ \"new\": \"B\", \"old\": \"A\", \"section\": \"intent\" }\n```"
                    .into(),
        };
        assert_eq!(
            spec_ruling_identity(&titled),
            spec_ruling_identity(&reformatted)
        );
    }

    #[test]
    fn ruling_budget_refusal_reports_changed_section_bytes_and_total() {
        let before = document_with(
            &[
                ("intent", &"a".repeat(99_000)),
                ("constraints", "é"),
                ("unchanged", "fixed"),
            ],
            &"r".repeat(10_000),
        );
        let mut after = before.clone();
        after.sections.insert("intent".into(), "b".repeat(101_000));
        after.sections.insert("constraints".into(), "xx".into());
        after.sections.insert("added".into(), "new".into());
        let refusal = spec_ruling_budget_failure(&before, &after).unwrap();
        for expected in [
            "fold_over_budget guard",
            "| intent | 99000 | 101000 |",
            "| constraints | 2 | 2 |",
            "| added | 0 | 3 |",
            "| Total | 99007 | 101010 |",
            "101010 counted section-body bytes, 1010 over the 100000 ceiling",
        ] {
            assert!(refusal.contains(expected), "{refusal}");
        }
        assert!(!refusal.contains("unchanged"), "{refusal}");
        assert!(!refusal.contains(SPEC_REFIRE_RULINGS_SECTION), "{refusal}");
        assert!(spec_ruling_budget_failure(&before, &before).is_none());
    }

    #[test]
    fn ruling_room_warning_uses_counted_bytes_and_the_five_percent_boundary() {
        for (bytes, warns) in [
            (90_000, false),
            (94_999, false),
            (95_000, true),
            (96_000, true),
            (100_000, true),
        ] {
            let document = document_with(&[("intent", &"a".repeat(bytes))], &"r".repeat(20_000));
            let warning = spec_ruling_room_warning(&document);
            assert_eq!(warning.is_some(), warns, "{bytes}");
            if let Some(warning) = warning {
                assert!(
                    warning.contains(&format!(
                        "{bytes} counted section-body bytes of the 100000-byte ceiling, {} left",
                        100_000 - bytes
                    )),
                    "{warning}"
                );
                assert!(
                    warning.contains("adds more than that is refused"),
                    "{warning}"
                );
            }
        }
    }

    #[test]
    fn plain_replace_quotes_the_reported_revision_paragraph_with_double_backticks() {
        let old = "(as of b2b2b2b2b2b2, `runner/events.rs:20-24`, `wire.rs:40-46`)";
        let new = "(pinned citations: `runner/events.rs:20-24`, `wire.rs:40-46`)";
        let document = document_with(
            &[("constraints", &format!("Before {old} after."))],
            &format!("Replace in constraints: ``{old}`` with ``{new}``"),
        );
        let plan = spec_ruling_plan(&document).expect("nested backticks are quoted mechanically");
        assert_eq!(
            plan.apply(&document).sections["constraints"],
            format!("Before {new} after.")
        );
        assert!(plan.ordinary.is_empty());
    }

    #[test]
    fn replacement_code_spans_close_only_at_the_next_equal_width_run() {
        assert_eq!(
            spec_backtick_span("``a`b```c``tail"),
            Some(("a`b```c", "tail"))
        );
        assert_eq!(spec_backtick_span("`a``b`tail"), Some(("a``b", "tail")));
        assert_eq!(
            spec_backtick_span("```a``b`c````d```tail"),
            Some(("a``b`c````d", "tail"))
        );
        assert_eq!(spec_backtick_span("``unclosed`"), None);
        let document = document_with(
            &[("intent", "α`β```γ")],
            "Replace in intent: ``α`β```γ`` with `done`",
        );
        assert_eq!(
            spec_ruling_plan(&document)
                .unwrap()
                .apply(&document)
                .sections["intent"],
            "done"
        );
    }

    #[test]
    fn replacement_code_spans_remove_one_pair_of_padding_spaces() {
        for width in 2..=5 {
            let delimiter = "`".repeat(width);
            let quoted = format!("{delimiter} `old` {delimiter}tail");
            assert_eq!(spec_backtick_span(&quoted), Some(("`old`", "tail")));
        }
        assert_eq!(spec_backtick_span("` old `tail"), Some(("old", "tail")));
        assert_eq!(
            spec_backtick_span("``  `old`  ``tail"),
            Some((" `old` ", "tail"))
        );
        assert_eq!(spec_backtick_span("``   ``tail"), Some(("   ", "tail")));
        assert_eq!(spec_backtick_span("`` `old```tail"), None);
    }

    #[test]
    fn malformed_mechanical_lines_never_become_ordinary_guidance() {
        for command in [
            "Replace in intent: `Ship A. with `Ship B.`",
            "Replace in intent: ``Ship A.` with `Ship B.``",
            "Replace in intent (occurrence 0): `Ship A.` with `Ship B.`",
            "Replace in intent: `Ship A.` with `Ship B.` trailing text",
            "Add to intent (occurrence 2): text",
            "Append to intent (occurrence 2): text",
        ] {
            let document = document_with(
                &[("intent", "Ship A.")],
                &format!("Ordinary guidance.\n{command}"),
            );
            let error = spec_ruling_plan(&document)
                .err()
                .expect("a malformed command must refuse");
            assert_eq!(error.code, "plain_section_ruling_format");
            assert!(
                error
                    .message
                    .contains("doesn't parse, so nothing was applied"),
                "{}",
                error.message
            );
            assert!(error.message.contains(command), "{}", error.message);
        }
    }

    #[test]
    fn plain_replace_applies_to_the_section_body_itself() {
        let document = document_with(
            &[("intent", "Ship A. Ship B.")],
            "R1. Replace in intent: `Ship A.` with `Ship C.`",
        );
        let plan = spec_ruling_plan(&document).expect("a single-span replace is mechanical");
        assert_eq!(
            plan.replacements.get("intent").map(String::as_str),
            Some("Ship C. Ship B.")
        );
        assert_eq!(
            plan.dispositions.get("R1").map(String::as_str),
            Some("replaced")
        );
        assert!(plan.ordinary.is_empty(), "{}", plan.ordinary);
        assert_eq!(plan.apply(&document).sections["intent"], "Ship C. Ship B.");
    }

    #[test]
    fn plain_replace_zero_occurrences_refuses_naming_the_count() {
        let document = document_with(
            &[("intent", "Ship A.")],
            "R1. Replace in intent: `Ship Z.` with `Ship C.`",
        );
        let error = match spec_ruling_plan(&document) {
            Ok(_) => panic!("a span that never occurs must refuse"),
            Err(error) => error,
        };
        assert_eq!(error.code, "replace_section_occurrence");
        assert!(error.message.contains("0 time(s)"), "{}", error.message);
    }

    #[test]
    fn plain_replace_ambiguous_span_without_occurrence_refuses_naming_the_count() {
        let document = document_with(
            &[("intent", "Ship A. Ship A.")],
            "R1. Replace in intent: `Ship A.` with `Ship C.`",
        );
        let error = match spec_ruling_plan(&document) {
            Ok(_) => panic!("an ambiguous span must refuse"),
            Err(error) => error,
        };
        assert_eq!(error.code, "replace_section_occurrence");
        assert!(error.message.contains("2 time(s)"), "{}", error.message);
        assert!(
            error.message.contains("(occurrence N)"),
            "{}",
            error.message
        );
    }

    #[test]
    fn plain_replace_occurrence_selector_replaces_the_nth_span() {
        let document = document_with(
            &[("intent", "Ship A. Ship A.")],
            "R1. Replace in intent (occurrence 2): `Ship A.` with `Ship C.`",
        );
        let plan = spec_ruling_plan(&document).expect("an explicit occurrence selects the span");
        assert_eq!(
            plan.replacements.get("intent").map(String::as_str),
            Some("Ship A. Ship C.")
        );
    }

    #[test]
    fn plain_replace_out_of_range_occurrence_refuses_naming_the_count() {
        let document = document_with(
            &[("intent", "Ship A. Ship A.")],
            "R1. Replace in intent (occurrence 3): `Ship A.` with `Ship C.`",
        );
        let error = match spec_ruling_plan(&document) {
            Ok(_) => panic!("an out-of-range occurrence must refuse"),
            Err(error) => error,
        };
        assert_eq!(error.code, "replace_section_occurrence");
        assert!(error.message.contains("2 time(s)"), "{}", error.message);
    }

    #[test]
    fn plain_replace_unknown_section_refuses_the_target() {
        let document = document_with(
            &[("intent", "Ship A.")],
            "R1. Replace in missing_section: `Ship A.` with `Ship C.`",
        );
        let error = match spec_ruling_plan(&document) {
            Ok(_) => panic!("an unknown section must refuse"),
            Err(error) => error,
        };
        assert_eq!(error.code, "replace_section_target");
    }

    #[test]
    fn unlabelled_replace_starts_its_own_ruling_item() {
        let items = spec_ruling_items("Some prose.\n\nReplace in intent: `Ship A.` with `Ship C.`");
        assert_eq!(items.len(), 2, "{items:?}");
        assert_eq!(items[1].text, "Replace in intent: `Ship A.` with `Ship C.`");
    }
}

#[cfg(test)]
mod route_selection_exhausted_tests {
    use super::route_selection_exhausted;
    use cortexkit_role_routing::errors::{NoRouteReason, PinUnavailableReason, Refusal};
    use prefrontal_base::routing_cooldown::v1_select_refusal_error;

    /// A routing/v1 refusal counts as exhausted routes by its code alone:
    /// an untimed `no_route` is exhaustion; a pin or ownership refusal is not,
    /// even though their wording names no route; a timed `no_route` is a wait.
    #[test]
    fn v1_route_exhaustion_is_read_from_the_refusal_code() {
        assert!(route_selection_exhausted(&v1_select_refusal_error(
            &Refusal::no_route(NoRouteReason::AllInadequate, None,)
        )));
        let mut reworded = Refusal::no_route(NoRouteReason::NoAvailableModel, None);
        reworded.message = "nothing fits".into();
        assert!(route_selection_exhausted(&v1_select_refusal_error(
            &reworded
        )));
        let mut pin = Refusal::pin_unavailable("p/m", PinUnavailableReason::UnknownModel, None);
        pin.message = "no route for the pin".into();
        assert!(!route_selection_exhausted(&v1_select_refusal_error(&pin)));
        assert!(!route_selection_exhausted(&v1_select_refusal_error(
            &Refusal::consumer_not_owned("lab")
        )));
        assert!(!route_selection_exhausted(&v1_select_refusal_error(
            &Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some(4_000_000_000_000),)
        )));
        assert!(route_selection_exhausted(
            "route.select handler error no_available_model: no admissible route"
        ));
    }
}

#[cfg(test)]
mod draft_path_tests {
    use super::read_spec_draft_under_caller;

    #[test]
    fn a_draft_under_the_renamed_folder_names_both_paths() {
        let scratch = prefrontal_core_store::ScratchDir::new("spec-draft-renamed-folder");
        let root = scratch.path();
        std::fs::create_dir_all(root.join(".cortexkit/alfonso/drafts")).unwrap();
        std::fs::write(root.join(".cortexkit/alfonso/drafts/d.md"), "draft\n").unwrap();
        let error = read_spec_draft_under_caller(
            &root.to_string_lossy(),
            &[],
            &root
                .join(".cortexkit/alfonso/drafts/d.md")
                .to_string_lossy(),
        )
        .unwrap_err();
        let translated = root
            .join(".cortexkit")
            .join("prefrontal")
            .join("drafts")
            .join("d.md");
        assert!(
            error.contains(&format!(
                "draft file does not exist at {}",
                translated.display()
            )),
            "{error}"
        );
        assert!(
            error.contains("write drafts under `.cortexkit/prefrontal/drafts/`"),
            "{error}"
        );

        std::fs::create_dir_all(root.join(".cortexkit/prefrontal/drafts")).unwrap();
        let missing = read_spec_draft_under_caller(
            &root.to_string_lossy(),
            &[],
            &root
                .join(".cortexkit/prefrontal/drafts/none.md")
                .to_string_lossy(),
        )
        .unwrap_err();
        assert!(!missing.contains("since the rename"), "{missing}");
    }
}

#[cfg(test)]
#[path = "runtime_tests/spec_draft_validation.rs"]
mod spec_draft_validation_tests;

#[cfg(test)]
mod run_provider_code_tests {
    use super::*;
    use prefrontal_base::broca_run_provider_code_samples::PAIRS;

    #[test]
    fn run_provider_code_spec_member_failure_does_not_gain_retry() {
        for pair in PAIRS {
            for sample in [&pair.before, &pair.after] {
                let result = sample.result();
                let status = sample.status();
                let control: Value = serde_json::from_slice(sample.control).unwrap();
                let head = sample.head();
                for error in [
                    result.error.as_ref(),
                    status.error.as_ref(),
                    control["unit"].get("error"),
                    head.get("last_run_error"),
                ]
                .into_iter()
                .flatten()
                {
                    // The outer diagnostic may be the provider code or
                    // `confirmed_terminal_no_output`; neither grants a retry.
                    for code in [
                        "confirmed_terminal_no_output",
                        error["provider_code"]
                            .as_str()
                            .unwrap_or("confirmed_terminal_no_output"),
                    ] {
                        let failure = json!({"code":code,"provider":error}).to_string();
                        assert!(
                            !spec_member_failure_is_retryable(Some(&failure)),
                            "{}: {failure}",
                            pair.name
                        );
                    }
                }
            }
        }
    }
}

use crate::spec::panel_carry::member_slot_index as member_slot;

#[cfg(test)]
mod spec_report_rendering_tests {
    use super::{render_spec_clarifications_report, render_spec_document_report_json};

    #[test]
    fn folded_spec_report_renders_paragraphs_without_long_json_lines() {
        let source = r#"{"schema":1,"sections":{"constraints":"The first paragraph stays short.\n\nA second short paragraph remains on its own line."}}"#;
        let report = render_spec_document_report_json(source);

        assert!(report.starts_with("Schema: 1\n\n### constraints\n\n"));
        assert!(report.contains(
            "The first paragraph stays short.\n\nA second short paragraph remains on its own line."
        ));
        assert!(
            !report.contains("\\n"),
            "section newlines are real Markdown newlines"
        );
        assert!(report.lines().all(|line| line.len() <= 2_000));
    }

    #[test]
    fn folded_spec_report_fences_headings_and_code_blocks_without_closing_early() {
        let section = "Opening text.\n\n```rust\nfn example() {}\n```\n\n~~~~text\nclose me?\n~~~~\n\n### Internal heading\n\nFinal text.";
        let source = serde_json::json!({
            "schema": 1,
            "sections": { "constraints": section },
        })
        .to_string();
        let report = render_spec_document_report_json(&source);

        assert!(report.contains(&format!("`````\n{section}\n`````")));
        assert!(report.contains("### constraints\n\n`````"));
        assert!(report.contains("\n### Internal heading\n"));
    }

    #[test]
    fn failed_report_clarifications_render_multiline_values_as_markdown() {
        let source = serde_json::json!([{
            "kind": "answer",
            "ask_id": "clarify-1",
            "question": "First question paragraph.\n\nSecond question paragraph.",
            "answer": "First answer paragraph.\n\nSecond answer paragraph.",
            "recorded_at": 7,
        }])
        .to_string();
        let report = render_spec_clarifications_report(&source);

        assert!(report.contains("### answer 1"));
        assert!(report.contains("First question paragraph.\n\nSecond question paragraph."));
        assert!(report.contains("First answer paragraph.\n\nSecond answer paragraph."));
        assert!(!report.contains("\\n"));
        assert!(report.lines().all(|line| line.len() <= 2_000));
    }
}
