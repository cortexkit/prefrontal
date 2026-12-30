//! Specification domain-local structural tests.

use crate::clock::now_ms;
use crate::manager_runtime::tests::{runtime, runtime_with_seated_panel};
use crate::manager_runtime::{ManagerRuntime, SPEC_DRAFT_MAX_BYTES};
use crate::op_error::ManagerOpError;
use crate::runtime_tests::consult_worktree::consult::{
    create_runtime_consult, evidence_test_params, prepare_evidence_test_repo, MID_ROSTER,
};
use crate::runtime_tests::spec_campaign::campaign_scaffolding::{
    spec_consult_params, three_phase_invalid_spec_draft, valid_spec_draft,
};
use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
use prefrontal_campaign::consult::runtime::AthenaConsultParams;
use prefrontal_campaign::spec::runtime::{
    draft_reference_from_prompt, folded_spec_path_citations,
    folded_spec_path_citations_with_directory_fences, mint_directory_fence_refusal_at,
    mint_document_fence_citation_overlap_refusal, mint_fence_citation_overlap_refusal,
    normalize_mint_fences, reconcile_sectioned_content,
    reconcile_sectioned_content_with_known_sections, render_spec_convergence_diagnostics,
    render_spec_findings, render_spec_round_ledger, spec_document_sections_from_draft,
    spec_document_sections_from_draft_with_known_sections, spec_draft_known_section_names,
    spec_failure_notify_digest, validate_spec_draft, validate_spec_draft_for_fire,
    ValidatedSpecDraft,
};
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::campaign::types::{CampaignPhase, SpecRoundRecord};
use prefrontal_core::campaign::{
    SpecDocument, SpecFinding, SpecFindingCategory, SpecMintPolicy, SpecSlicePlan,
};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultKind, SpecDraftSnapshot};
use prefrontal_core::consult::LifecyclePhase;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub(super) const PAIRED_READS_ACCEPTANCE: &str =
    "Run the checks in src/screen_tests/paired_reads/*.";

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::schedule_driver_contract::{DomainDriver, RecoveryBudget, RecoveryCompletion};

    use crate::spec::{Spec, SpecRecoverySeam};

    struct RecoveryContext(Arc<AtomicUsize>);

    impl SpecRecoverySeam for RecoveryContext {
        fn spec_recovery_now_ms(&self) -> i64 {
            42
        }

        fn run_spec_recovery_rows(
            &self,
            budget: RecoveryBudget,
        ) -> impl std::future::Future<Output = usize> + Send {
            self.0
                .store(budget.work_item_limit().get(), Ordering::SeqCst);
            async { 1 }
        }
    }

    #[tokio::test]
    async fn spec_driver_forwards_a_finite_budget_through_its_narrow_recovery_seam() {
        let observed = Arc::new(AtomicUsize::new(0));
        let context = Arc::new(RecoveryContext(Arc::clone(&observed)));
        let spec = Spec::default();
        let mut driver = spec.recovery_driver(context);
        let result = driver
            .run_recovery_pass(RecoveryBudget::new(NonZeroUsize::new(3).unwrap()))
            .await;

        assert_eq!(driver.domain_name(), "spec");
        assert_eq!(observed.load(Ordering::SeqCst), 3);
        assert_eq!(driver.take_processed(), 1);
        assert_eq!(result.completion(), RecoveryCompletion::Complete);
    }
}

#[cfg(test)]
pub(crate) mod owner_loop_unit_tests {
    use crate::manager_runtime::ManagerRuntime;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::{
        acknowledge_send, authorize_test_spec_mint, consult_count, drive_mint_only_merge,
        frozen_payload, mint_only_generation_attempts, owner_candidate_plan,
        promote_gathered_mint_refire, ruling_pass_attempts, seed_fenced_file,
    };
    use prefrontal_campaign::consult::service_items::ConsultProbeScript;
    use prefrontal_campaign::spec::runtime::{
        failed_spec_refire_guidance, frozen_attempt_route_key, is_owner_guidance_ruling,
        mint_citation_park_ask_id, numbered_owner_ruling_chunks, owner_guidance_dispositions,
        owner_loop_answer_outcome, render_owner_guidance_report, render_spec_round_ledger,
        resolve_owner_loop_ask_answer, spec_recovery_answer, spec_refire_source_is_eligible,
        spec_ruling_application_report_path, SpecRecoveryAnswer, SpecRefireMode,
        OWNER_GUIDANCE_VALIDATION_KEY,
    };
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::PersistAnswerResult;
    use prefrontal_core::campaign::store::CampaignStore;
    use prefrontal_core::campaign::types::{
        CampaignPhase, MutationOutcome, SpecHoldingReason, SpecRoundRecord,
    };
    use prefrontal_core::campaign::{
        normative_ruling_ticketed_sections, MechanicalTrigger, SpecFindingCategory, SpecMintPolicy,
        SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
    };
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::types::{
        ConsultKind, ConsultPhase, FenceOutcome, LlmAttemptState,
    };
    use prefrontal_core::consult::LifecyclePhase;
    use prefrontal_core::manager::canonical::CanonicalPart;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core_store::{
        InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionVerdict,
        SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX, SPEC_RULING_APPLICATION_SUBJECT,
    };
    #[test]
    fn spec_resume_reminder_parser_accepts_current_builder_and_stored_legacy_payloads() {
        let command = render_spec_refire_command("ct_source");
        assert_eq!(command, "work(action=\"spec\", id=\"ct_source\")");
        for text in [command.clone(), command.replace("id=", "refire=")] {
            let payload = json!({"parts": [{"text": text}]}).to_string();
            assert_eq!(
                spec_resume_reminder_source_from_payload(&payload),
                Some("ct_source".to_string())
            );
        }
        let payload =
            json!({"parts": [{"text": render_spec_refire_command("wi_not_campaign")}]}).to_string();
        assert_eq!(spec_resume_reminder_source_from_payload(&payload), None);
    }

    #[test]
    fn spec_request_notes_use_the_package_ceiling_token_estimate() {
        let result = prefrontal_campaign::spec::runtime::append_request_notes_with_budget(
            "",
            "digest",
            &["x".to_string()],
            8,
        );

        assert_eq!(result, "digest");
    }

    #[test]
    fn legacy_supplied_prose_and_authored_headings_are_not_wrappers() {
        let body = "Prose before the title.\n\n### API rulings\n\nR77 Keep the public API synchronous.\n\n#### Details\n\nPreserve this too.";
        let mut document = SpecDocument::new();
        document.sections.insert(SPEC_REFIRE_RULINGS_SECTION.into(), format!("### supplied chair rulings file\n\n{body}\n\n### recorded owner answer 1\n\nCampaign `ct`, round 0, decision sequence 1 (source: owner decision):\n\nR99 New answer."));
        assert_eq!(legacy_supplied_rulings(&document), vec![body.to_string()]);
    }

    #[test]
    fn legacy_supplied_markdown_heading_retains_normative_body() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-legacy-heading", now_ms());
        let path = rt.core_ctx.project_root.join("root.md");
        root.spec_draft_path = Some(path.to_string_lossy().into_owned());
        let file = rt.core_ctx.project_root.join("chair.md");
        std::fs::write(
            &file,
            "# API rulings\n\nR77 Keep the public API synchronous.",
        )
        .unwrap();
        let validated = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let historical = spec_refire_rulings(Some(file.to_str().unwrap()), &[]).unwrap();
        let first = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            1,
            4,
            &document,
            historical.body.as_deref(),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        assert!(first.body.contains("R77 Keep the public API synchronous."));
        let validated =
            validate_spec_draft_snapshot_for_fire(path, first.body.into_bytes(), None, true)
                .unwrap();
        let folded = spec_document_from_draft(&validated);
        rt.campaign
            .retain_spec_refire_rulings(rt.campaign_ports(), &root, &folded, None)
            .unwrap();
        let ledger = rt
            .campaign
            .spec_refire_owner_answers(rt.campaign_ports(), &root)
            .unwrap();
        let current = spec_refire_rulings(None, &ledger).unwrap();
        let second = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            2,
            4,
            &folded,
            current.body.as_deref(),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        eprintln!(
            "heading import: ledger={}, original R77=true, next R77={}",
            ledger.len(),
            second.body.contains("R77")
        );
        assert!(
            second.body.contains("R77 Keep the public API synchronous."),
            "legacy heading terminated supplied-file extraction and erased its policy"
        );
    }

    /// A validation-only lineage stays rounds-only through a full refire, read
    /// from the ROOT draft file on disk so an owner can turn a running lineage
    /// rounds-only by editing it; a mint-only refire never carries the flag.
    #[test]
    fn refire_carries_validation_only_and_includes_from_the_root_draft() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-validation-only-refire", now_ms());
        let path = rt.core_ctx.project_root.join("root.md");
        let body = crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
            .replacen(
                "---\ntitle:",
                "---\nvalidation_only: true\nincludes:\n  - docs/rulings.md\ntitle:",
                1,
            );
        std::fs::write(&path, &body).unwrap();
        root.spec_draft_path = Some(path.to_string_lossy().into_owned());
        assert!(root_draft_declares_validation_only(&root));
        // The fire accepts every spelling of the value, so the refire must too:
        // otherwise the successor of a rounds-only campaign could start work.
        for spelling in ["TRUE", "True", "\"true\""] {
            let respelled = body.replacen(
                "validation_only: true",
                &format!("validation_only: {spelling}"),
                1,
            );
            assert!(
                validate_spec_draft_snapshot_for_fire(
                    path.clone(),
                    respelled.clone().into_bytes(),
                    None,
                    true,
                )
                .unwrap()
                .validation_only,
                "{spelling}"
            );
            std::fs::write(&path, &respelled).unwrap();
            assert!(root_draft_declares_validation_only(&root), "{spelling}");
        }
        std::fs::write(&path, &body).unwrap();
        let validated =
            validate_spec_draft_snapshot_for_fire(path.clone(), body.into_bytes(), None, true)
                .unwrap();
        assert!(validated.validation_only);
        assert_eq!(validated.includes, vec!["docs/rulings.md"]);
        let document = spec_document_from_draft(&validated);

        let full = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            1,
            4,
            &document,
            None,
            root_draft_declares_validation_only(&root),
            root.integration_ref.as_deref(),
            None,
            &root_draft_declared_includes(&root),
            &Default::default(),
        )
        .unwrap();
        let refired = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            full.body.clone().into_bytes(),
            None,
            true,
        )
        .unwrap();
        assert!(
            refired.validation_only,
            "a full refire of a validation-only lineage stays rounds-only: {}",
            full.body
        );
        assert_eq!(
            refired.includes,
            vec!["docs/rulings.md"],
            "a refire must carry the root draft's includes front matter: {}",
            full.body
        );

        let mint_only = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            1,
            4,
            &document,
            None,
            false,
            root.integration_ref.as_deref(),
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        let minted =
            validate_spec_draft_snapshot_for_fire(path, mint_only.body.into_bytes(), None, true)
                .unwrap();
        assert!(
            !minted.validation_only,
            "a mint-only refire must be able to mint"
        );

        std::fs::write(
            root.spec_draft_path.as_deref().unwrap(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        assert!(
            !root_draft_declares_validation_only(&root),
            "the root draft is read as it stands on disk"
        );
    }

    #[test]
    fn refire_preserves_prior_supplied_file_rulings() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-supplied-rulings", now_ms());
        let path = rt.core_ctx.project_root.join("root.md");
        root.spec_draft_path = Some(path.to_string_lossy().into_owned());
        let file = rt.core_ctx.project_root.join("chair.md");
        std::fs::write(&file, "R77 Keep the public API synchronous.").unwrap();
        let validated = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let first_rulings = spec_refire_rulings(Some(file.to_str().unwrap()), &[]).unwrap();
        let first = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            1,
            4,
            &document,
            first_rulings.body.as_deref(),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        assert!(first.body.contains("R77 Keep the public API synchronous."));
        let validated =
            validate_spec_draft_snapshot_for_fire(path, first.body.into_bytes(), None, true)
                .unwrap();
        root.spec_document_json =
            serde_json::to_string(&spec_document_from_draft(&validated)).unwrap();
        let folded = spec_refire_source_document(&root).unwrap();
        let next_rulings = spec_refire_rulings(
            None,
            &[owner_answer_decision(1, "R88 Keep backward compatibility.")],
        )
        .unwrap();
        let second = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            2,
            4,
            &folded,
            next_rulings.body.as_deref(),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        eprintln!(
            "first R77=true; second R77={}; second R88={}",
            second.body.contains("R77"),
            second.body.contains("R88")
        );
        assert!(
            second.body.contains("R77 Keep the public API synchronous."),
            "replacement erased the only retained supplied-file ruling"
        );
        rt.campaign
            .retain_spec_refire_rulings(rt.campaign_ports(), &root, &folded, None)
            .unwrap();
        rt.campaign
            .retain_spec_refire_rulings(rt.campaign_ports(), &root, &folded, None)
            .unwrap();
        let imported = rt.store.list_spec_decisions(&root.campaign_id).unwrap();
        assert_eq!(imported.len(), 1);
        assert_eq!(imported[0].kind, SpecDecisionKind::SuppliedRuling);
        assert!(imported[0]
            .trigger
            .as_ref()
            .unwrap()
            .contains("legacy_generated_section"));
        assert!(imported[0].trigger.as_ref().unwrap().contains("root.md"));
        rt.campaign
            .retain_spec_refire_rulings(
                rt.campaign_ports(),
                &root,
                &SpecDocument::new(),
                Some(file.to_str().unwrap()),
            )
            .unwrap();
        let ledger = rt
            .campaign
            .spec_refire_owner_answers(rt.campaign_ports(), &root)
            .unwrap();
        assert_eq!(ledger.len(), 2);
        assert!(ledger[1].trigger.as_ref().unwrap().contains("chair.md"));
        std::fs::remove_file(file).unwrap();
        let retained = spec_refire_rulings(None, &ledger).unwrap();
        let third = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            3,
            4,
            &SpecDocument::new(),
            retained.body.as_deref(),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        assert!(third.body.contains("R77 Keep the public API synchronous."));
    }
    /// Create campaign `id` as a refire of `source` whose fold is `document`.
    fn refired_campaign(
        rt: &ManagerRuntime,
        source: &CampaignRecord,
        id: &str,
        document: &SpecDocument,
    ) -> CampaignRecord {
        // Ledger entries belong to the first successor created at or after them;
        // keep this successor's creation strictly after the entries just recorded.
        std::thread::sleep(std::time::Duration::from_millis(3));
        create_test_campaign(rt, id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET refired_from=?2, spec_document_json=?3 WHERE campaign_id=?1",
            rusqlite::params![
                id,
                source.campaign_id,
                serde_json::to_string(document).unwrap()
            ],
        )
        .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(3));
        rt.store.get_campaign(id).unwrap().unwrap()
    }

    fn ledger_payloads(rt: &ManagerRuntime, source: &CampaignRecord) -> Vec<String> {
        rt.campaign
            .spec_refire_owner_answers(rt.campaign_ports(), source)
            .unwrap()
            .into_iter()
            .map(|decision| decision.payload_text)
            .collect()
    }

    /// A refire records its rulings file on its source before the successor
    /// exists. When the successor's ruling application then fails, the next
    /// refire must read the ledger exactly as it was before that refire; a
    /// failed record that repeated an id must not poison every later refire.
    #[test]
    fn failed_ruling_application_leaves_the_ruling_ledger_as_it_was() {
        let rt = runtime();
        let root = create_test_campaign(&rt, "ct-ledger-root", now_ms());
        let file = |name: &str, body: &str| {
            let path = rt.core_ctx.project_root.join(name);
            std::fs::write(&path, body).unwrap();
            path.to_string_lossy().into_owned()
        };
        let mut fold = SpecDocument::new();
        fold.sections.insert("design".into(), "Design.".into());
        rt.campaign
            .retain_spec_refire_rulings(
                rt.campaign_ports(),
                &root,
                &fold,
                Some(&file("committed.md", "R1. One.")),
            )
            .unwrap();
        let first = refired_campaign(&rt, &root, "ct-ledger-first", &fold);
        let before = ledger_payloads(&rt, &first);
        assert_eq!(before, vec!["R1. One.".to_string()]);

        // The refire from `first` records rulings whose application then fails.
        // Its rulings file repeats R16, so a ledger that kept it would fail the
        // ruling_ambiguity guard on every later refire.
        rt.campaign
            .retain_spec_refire_rulings(
                rt.campaign_ports(),
                &first,
                &fold,
                Some(&file(
                    "failed.md",
                    "R16. Sixteen.\n\nR16. Sixteen again.\n\nR17. Seventeen.",
                )),
            )
            .unwrap();
        let second = refired_campaign(&rt, &first, "ct-ledger-second", &fold);
        rt.store
            .record_spec_ruling_application_fallback(
                &second.campaign_id,
                None,
                "aggregator_emission_postcondition: acceptance_sketch",
                now_ms(),
            )
            .unwrap();
        assert_eq!(
            ledger_payloads(&rt, &second),
            before,
            "a failed application must leave the ledger as it was before its refire"
        );
        // The failed successor's own view still counts the rulings it tried.
        assert_eq!(
            rt.campaign
                .spec_recorded_chair_ruling_counts(rt.campaign_ports(), &second)
                .unwrap()
                .records,
            2
        );

        // The next refire names a new ruling only; it must not inherit the
        // failed record's duplicate R16.
        rt.campaign
            .retain_spec_refire_rulings(
                rt.campaign_ports(),
                &second,
                &fold,
                Some(&file("next.md", "R18. Eighteen.")),
            )
            .unwrap();
        let rulings = spec_refire_rulings(
            None,
            &rt.campaign
                .spec_refire_owner_answers(rt.campaign_ports(), &second)
                .unwrap(),
        )
        .unwrap()
        .body
        .unwrap();
        let mut refire = fold.clone();
        refire
            .sections
            .insert(SPEC_REFIRE_RULINGS_SECTION.into(), rulings);
        let plan = spec_ruling_plan(&refire)
            .expect("the failed record's duplicate id must not reach the next refire");
        assert_eq!(plan.ordinary_ids, vec!["R1", "R18"]);
    }

    /// The owner resends a ruling after its application failed, or after its
    /// campaign was cancelled before that step. The resent copy
    /// replaces nothing twice: the projection holds one copy, and the
    /// application must apply it rather than call it unchanged, because the
    /// failed source's fold never took it in.
    #[test]
    fn resent_ruling_that_was_never_applied_is_applied_once() {
        let rt = runtime();
        let root = create_test_campaign(&rt, "ct-resend-root", now_ms());
        let mut fold = SpecDocument::new();
        fold.sections.insert("design".into(), "Design.".into());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![root.campaign_id, serde_json::to_string(&fold).unwrap()],
        )
        .unwrap();
        let mut ruled = fold.clone();
        ruled.sections.insert(
            SPEC_REFIRE_RULINGS_SECTION.into(),
            "R16. Slice work keeps the `design` wording.".into(),
        );
        for (id, recorded) in [
            ("ct-resend-failed", Some("fallback")),
            ("ct-resend-cancelled", None),
            ("ct-resend-applied", Some("applied")),
        ] {
            let source = refired_campaign(&rt, &root, id, &ruled);
            if recorded == Some("applied") {
                conn.execute(
                    "INSERT INTO spec_ruling_application
                     (campaign_id, attempt_id, outcome, applied_sections_json, created_at_ms)
                     VALUES (?1, NULL, 'applied', '[\"design\"]', 1)",
                    [id],
                )
                .unwrap();
            } else if recorded.is_some() {
                rt.store
                    .record_spec_ruling_application_fallback(
                        id,
                        None,
                        "ruling_ambiguity guard: duplicate ruling id R16",
                        now_ms(),
                    )
                    .unwrap();
            }
            let successor = refired_campaign(&rt, &source, &format!("{id}-next"), &ruled);
            let plan = rt
                .campaign
                .spec_refire_application_plan(rt.campaign_ports(), &successor, &ruled)
                .unwrap();
            if recorded != Some("applied") {
                assert_eq!(
                    plan.ordinary_ids,
                    vec!["R16"],
                    "a ruling that {id} never applied must be applied now"
                );
            } else {
                assert!(
                    plan.ordinary_ids.is_empty(),
                    "a ruling the source applied stays unchanged"
                );
                assert_eq!(plan.dispositions["R16"], "unchanged");
            }
        }
    }

    /// Supplied ruling files keep stable ids. Identical text is kept once,
    /// and different text under that id replaces the previous file's text.
    #[test]
    fn repeated_ruling_id_is_idempotent_or_supersedes_and_one_file_cannot_repeat_it() {
        let recorded = supplied_ruling_decision(0, "R16. Sixteen.");
        let same = spec_ruling_items("R16. Sixteen.");
        let changed = spec_ruling_items("R16. Sixteen, corrected.\n\nR19. New.");
        assert_eq!(
            spec_refire_ruling_repeats_line(std::slice::from_ref(&recorded), &same).unwrap(),
            "rulings already recorded: R16 unchanged."
        );
        assert_eq!(
            spec_refire_ruling_repeats_line(std::slice::from_ref(&recorded), &changed).unwrap(),
            "rulings already recorded: R16 replaced by the new text."
        );
        assert_eq!(
            spec_refire_ruling_repeats_line(
                std::slice::from_ref(&recorded),
                &spec_ruling_items("R19. New.")
            ),
            None
        );
        for (resent, kept) in [
            ("R16. Sixteen.", "R16. Sixteen."),
            ("R16. Sixteen, corrected.", "R16. Sixteen, corrected."),
        ] {
            let mut later = supplied_ruling_decision(1, resent);
            later.campaign_id = "ct-later".into();
            let body = spec_refire_rulings(None, &[recorded.clone(), later])
                .unwrap()
                .body
                .unwrap();
            let ids = spec_ruling_items(&body)
                .into_iter()
                .map(|item| item.id)
                .collect::<Vec<_>>();
            assert_eq!(ids, vec!["R16"], "{body}");
            assert!(body.contains(kept), "{body}");
        }
        let refusal =
            spec_refire_repeated_ruling_id_refusal(&spec_ruling_items("R16. One.\n\nR16. Two."))
                .unwrap();
        assert!(
            refusal.contains("uses ruling id R16 more than once"),
            "{refusal}"
        );
        assert!(
            refusal.contains("the new text replaces the recorded text"),
            "{refusal}"
        );
        assert_eq!(spec_refire_repeated_ruling_id_refusal(&changed), None);
    }

    #[test]
    fn same_heading_code_span_changes_are_not_unchanged_rulings() {
        let old = "### R25. Release command\n\nRun `ship  stable` in `design`.";
        for changed in [
            "### R25. Release command\n\nRun `ship stable` in `design`.",
            "### R25. Release command\n\nRun ``ship  stable`` in `design`.",
            "### R25. Release command\n\nRun `ship\tstable` in `design`.",
        ] {
            let recorded = supplied_ruling_decision(0, old);
            let items = spec_ruling_items(changed);
            assert_eq!(
                spec_refire_ruling_repeats_line(&[recorded.clone()], &items).unwrap(),
                "rulings already recorded: R25 replaced by the new text."
            );
            let later = supplied_ruling_decision(1, changed);
            let projection = spec_refire_rulings(None, &[recorded, later])
                .unwrap()
                .body
                .unwrap();
            assert_eq!(spec_ruling_items(&projection), items);
        }
        let wrapped =
            spec_ruling_items("### R25. Release command\n\nRun `ship  stable`\nin `design`.");
        assert_eq!(
            spec_refire_ruling_repeats_line(&[supplied_ruling_decision(0, old)], &wrapped).unwrap(),
            "rulings already recorded: R25 unchanged."
        );
    }

    #[test]
    fn concurrent_draft_publication_is_idempotent() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("published.md");
        let draft = SpecRefireDraft {
            directory: rt.core_ctx.project_root.clone(),
            stem: "published".into(),
            lineage_depth: 1,
            body: "complete normative draft\n".repeat(10000),
        };
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                barrier.wait();
                draft.write_at(&path)
            });
            let second = scope.spawn(|| {
                barrier.wait();
                draft.write_at(&path)
            });
            assert_eq!(first.join().unwrap().unwrap(), path.to_string_lossy());
            assert_eq!(second.join().unwrap().unwrap(), path.to_string_lossy());
        });
        assert_eq!(std::fs::read_to_string(path).unwrap(), draft.body);
    }

    #[test]
    fn supplied_reaffirmation_has_newest_precedence() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("rulings.md");
        std::fs::write(&path, "R21. Choose A.").unwrap();
        let answers = vec![
            supplied_ruling_decision(0, "R21. Choose A."),
            supplied_ruling_decision(1, "R21. Choose B."),
        ];
        let body = spec_refire_rulings(Some(path.to_str().unwrap()), &answers)
            .unwrap()
            .body
            .unwrap();
        assert!(body.contains("R21. Choose A."));
        assert!(!body.contains("R21. Choose B."));
        assert!(body.contains("supplied chair rulings file"));
    }

    #[test]
    fn projection_replacement_preserves_owner_rulings_sections() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-projection-owner", now_ms());
        root.spec_draft_path = Some(
            rt.core_ctx
                .project_root
                .join("root.md")
                .to_string_lossy()
                .into_owned(),
        );
        let mut document = SpecDocument::new();
        document.sections.insert(
            "owner_rulings".into(),
            "Keep the supplied non-ledger owner policy.".into(),
        );
        document.sections.insert(
            SPEC_REFIRE_RULINGS_SECTION.into(),
            "R21. Old policy.".into(),
        );
        let draft = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            2,
            4,
            &document,
            Some("R21. New policy."),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        assert!(draft
            .body
            .contains("Keep the supplied non-ledger owner policy."));
        assert!(!draft.body.contains("Old policy"));
        assert!(draft.body.contains("New policy"));
    }

    #[test]
    fn newest_reaffirmed_ruling_wins() {
        let mut answers = vec![
            supplied_ruling_decision(0, "R21. Choose A."),
            supplied_ruling_decision(1, "R21. Choose B."),
            supplied_ruling_decision(2, "R21. Choose A."),
        ];
        for (depth, answer) in answers.iter_mut().enumerate() {
            answer.campaign_id = format!("ct-refire-{depth}");
        }
        let body = spec_refire_rulings(None, &answers).unwrap().body.unwrap();
        assert!(
            body.contains("R21. Choose A."),
            "latest chair reversal was discarded: {body}"
        );
        assert!(
            !body.contains("R21. Choose B."),
            "superseded ruling remains: {body}"
        );
    }

    #[test]
    fn three_refires_do_not_reembed_old_ruling_sections() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-three-refires", now_ms());
        let path = rt.core_ctx.project_root.join("root.md");
        root.spec_draft_path = Some(path.to_string_lossy().into_owned());
        let validated = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let mut document = spec_document_from_draft(&validated);
        let mut answers = Vec::new();
        for depth in 1..=3 {
            let mut answer =
                owner_answer_decision(depth as i64, &format!("R21. Use policy {depth}."));
            answer.campaign_id = format!("ct-refire-{depth}");
            answers.push(answer);
            let rulings = spec_refire_rulings(None, &answers).unwrap();
            let draft = assemble_spec_refire_draft(
                &rt.core_ctx.project_root.to_string_lossy(),
                &root,
                &root.campaign_id,
                depth,
                4,
                &document,
                rulings.body.as_deref(),
                false,
                None,
                None,
                &[],
                &Default::default(),
            )
            .unwrap();
            let validated = validate_spec_draft_snapshot_for_fire(
                path.clone(),
                draft.body.into_bytes(),
                None,
                true,
            )
            .unwrap();
            document = spec_document_from_draft(&validated);
        }
        let text = document.text();
        eprintln!(
            "ruling occurrences={}",
            text.matches("R21. Use policy").count()
        );
        assert_eq!(
            text.matches("R21. Use policy").count(),
            3,
            "each record appears once: {text}"
        );
        for policy in 1..=3 {
            assert!(
                text.contains(&format!("R21. Use policy {policy}.")),
                "{text}"
            );
        }
    }

    #[test]
    fn real_refire_validation_exempts_generated_rulings() {
        let rt = runtime();
        let mut root = create_test_campaign(&rt, "ct-ruling-budget", now_ms());
        let path = rt.core_ctx.project_root.join("budget.md");
        root.spec_draft_path = Some(path.to_string_lossy().into_owned());
        let validated = validate_spec_draft_snapshot_for_fire(
            path.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let rulings = format!("R21 {}", "normative words ".repeat(7000));
        let draft = assemble_spec_refire_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            &root,
            &root.campaign_id,
            1,
            4,
            &document,
            Some(&rulings),
            false,
            None,
            None,
            &[],
            &Default::default(),
        )
        .unwrap();
        enforce_spec_draft_size(
            draft.body.as_bytes(),
            &spec_refire_section_byte_breakdown(&document, Some(&rulings)),
        )
        .expect("assembly budget accepts owner text below limit");
        let result =
            validate_spec_draft_snapshot_for_fire(path, draft.body.into_bytes(), None, true);
        assert!(
            result.is_ok(),
            "second fire gate counted pipeline rulings against the owner: {:?}",
            result.err()
        );
    }

    use crate::clock::now_ms;
    use crate::llm_runner_consumer::{
        LlmRunnerLineageRunState, LlmRunnerReadSnapshot, LlmRunnerStatusSnapshot,
    };
    use crate::manager_runtime::SPEC_REFIRE_RULINGS_SECTION;
    use crate::op_error::ManagerOpError;
    use crate::routing_cooldown::PanelMember;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::project_report_folder;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign;
    use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
    use prefrontal_campaign::consult::runtime::{
        attempt_reply_repair_marker, member_consult_prompt, package_replacement_text,
        render_consult_member_view, render_mechanical_assessment, synthesizer_consult_prompt,
        AthenaConsultParams,
    };
    use prefrontal_campaign::gather_evidence::runtime::gather_consult_prompt_for;
    use prefrontal_campaign::spec::runtime::{
        assemble_spec_refire_draft, campaign_normative_rulings, enforce_spec_draft_size,
        fold_refire_ruling_sources, inline_rulings_from_answer_text, is_mechanical_spec_finding,
        legacy_supplied_rulings, owner_loop_answer_guidance, owner_loop_ask_options,
        owner_loop_boundary_action, parse_owner_loop_assessment, recorded_chair_ruling_count,
        render_owner_loop_escalation_ask, render_owner_loop_escalation_wake,
        render_owner_loop_park_ack, render_spec_failure_report, render_spec_member_package,
        render_spec_refire_command, render_spec_round_seat_honesty,
        render_spec_supersession_correction, root_draft_declared_includes,
        root_draft_declares_validation_only, ruling_paragraph_id, spec_aggregator_prompt,
        spec_aggregator_prompt_messages, spec_document_from_draft, spec_is_mint_only_refire,
        spec_member_first_sentence, spec_member_prompt, spec_mint_only_aggregator_prompt,
        spec_refire_repeated_ruling_id_refusal, spec_refire_ruling_repeats_line,
        spec_refire_rulings, spec_refire_section_byte_breakdown, spec_refire_source_document,
        spec_resume_reminder_source_from_payload, spec_round_seat_honesty,
        spec_ruling_application_prompt_for_plan, spec_ruling_application_rulings,
        spec_ruling_items, spec_ruling_plan, stamped_finding_ids_summary, stored_spec_document,
        validate_spec_draft, validate_spec_draft_snapshot_for_fire, write_spec_mint_review_output,
        MintOnlyRulingPass, OwnerContinueGrant, OwnerLoopAnswer, OwnerLoopAskKind,
        OwnerLoopAssessmentContext, OwnerLoopBoundaryAction, OwnerLoopParkDrive,
        SpecChairRulingCounts, SpecRefireDraft, SpecRoundCap, SpecRoundSeatHonesty,
        OWNER_CONTINUE_GRANT_EXHAUSTED, SPEC_MECHANICAL_SLICE_PLAN_REJECTION_PREFIX,
        SPEC_ROUND_CAP_REACHED, SPEC_UNLABELLED_GUIDANCE_ID,
    };
    use prefrontal_core::campaign::types::CampaignRecord;
    use prefrontal_core::campaign::{
        ConvergenceAssessment, SpecAggregatorReply, SpecDocument, SpecFinding, SpecNormativeRuling,
        Verdict, SPEC_FINDING_CATEGORIES,
    };
    use prefrontal_core::consult::types::{LlmAttemptRecord, PanelRoundRecord};
    use prefrontal_core::manager::canonical::CanonicalMessage;
    use prefrontal_core_store::SpecDecisionRecord;
    use serde_json::{json, Value};
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    fn runtime() -> Arc<ManagerRuntime> {
        let rt = crate::manager_runtime::tests::runtime();
        rt.campaign.consult.use_manual_drives_for_test();
        rt
    }

    async fn await_consult_kick(rt: &Arc<ManagerRuntime>, id: &str) {
        struct ObservedDrive {
            rt: Arc<ManagerRuntime>,
            finished: Option<tokio::sync::oneshot::Sender<()>>,
        }
        impl crate::consult::ConsultDriveSeam for ObservedDrive {
            async fn run_consult_drive_seam(&self, id: String) {
                crate::consult::ConsultDriveSeam::run_consult_drive_seam(
                    &self.rt.owned_campaign_context(),
                    id,
                )
                .await;
            }

            fn rearm_consult_recovery_after_drive(&self) {
                crate::consult::ConsultDriveSeam::rearm_consult_recovery_after_drive(
                    &self.rt.owned_campaign_context(),
                );
            }
        }
        impl Drop for ObservedDrive {
            fn drop(&mut self) {
                let _ = self.finished.take().unwrap().send(());
            }
        }
        let (finished, completion) = tokio::sync::oneshot::channel();
        rt.campaign.consult.kick(
            Arc::new(ObservedDrive {
                rt: rt.clone(),
                finished: Some(finished),
            }),
            id.to_string(),
        );
        // The context is dropped after the worker releases its claim and queue
        // membership, or immediately when a manual-drive fixture rejects the kick.
        tokio::time::timeout(std::time::Duration::from_secs(10), completion)
            .await
            .expect("consult kick completes")
            .expect("kick completion sender survives");
    }

    #[tokio::test]
    async fn manual_owner_loop_fixture_keeps_mint_fence_across_awaited_kicks() {
        async fn mint_after_kicks(rt: Arc<ManagerRuntime>) -> Result<bool, ManagerOpError> {
            let id = "ct_manual_mint_fence";
            create_test_campaign(&rt, id, now_ms());
            seed_fenced_file(&rt.core_ctx.project_root, "src/only.rs");
            crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(
                &rt.core_ctx.project_root,
            );
            let document = SpecDocument {
                sections: BTreeMap::from([
                    ("intent".into(), "Implement `src/only.rs`.".into()),
                    (
                        "constraints".into(),
                        "Keep existing callers working.".into(),
                    ),
                    (
                        "acceptance_sketch".into(),
                        "The module passes its test.".into(),
                    ),
                    ("non_goals".into(), "No unrelated changes.".into()),
                    ("open_questions".into(), "- None.".into()),
                ]),
                ..SpecDocument::new()
            };
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE consult SET consult_kind='spec',phase='mint',round=-1,caller_session=NULL WHERE consult_id=?1", [id]).unwrap();
            conn.execute("UPDATE campaign SET phase='mint',round_cursor=-1,spec_document_json=?2,slice_plan_json=?3 WHERE campaign_id=?1",
                rusqlite::params![id, serde_json::to_string(&document).unwrap(), owner_candidate_plan().to_string()]).unwrap();
            drop(conn);
            authorize_test_spec_mint(&rt, id, now_ms());
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            // These refire tests exercise mint, not dispatch, and omit a caller
            // session. A real kick can mint first, then fail dispatch and terminalize
            // the campaign while the test still holds its mint snapshot. Await both
            // passes rather than depending on the executor to schedule them here.
            await_consult_kick(&rt, id).await;
            await_consult_kick(&rt, id).await;
            assert!(
                rt.core_ctx.project_root.join(".git").is_dir(),
                "the repository survives both kicks"
            );
            rt.campaign
                .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
                .await
        }

        let automatic = crate::manager_runtime::tests::runtime();
        let error = mint_after_kicks(automatic.clone()).await.unwrap_err();
        let snapshot = automatic
            .store
            .get_consult_snapshot("ct_manual_mint_fence")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.consult.phase.token(), "failed");
        assert!(snapshot
            .consult
            .terminal_reason
            .as_deref()
            .unwrap()
            .contains("spec dispatcher has no caller session"));
        assert!(
            error
                .message
                .contains("composed spec mint lost its campaign fence"),
            "{}",
            error.message
        );
        assert!(mint_after_kicks(runtime()).await.unwrap());
    }

    #[test]
    fn spec_member_system_contract() {
        let rendered = crate::spec::campaign::embedded_role_prefix("spec.member").replace(
            "{{ contract }}",
            &crate::persona::role::contract::spec::derive_spec_member_contract(),
        );
        for category in SPEC_FINDING_CATEGORIES {
            assert!(rendered.lines().any(|line| line.starts_with(&format!(
                "{}: {}",
                category.token(),
                category.definition()
            ))));
        }
        for rule in [
            "one reviewer on a specification panel",
            "adversarial on purpose",
            "canonical section id",
            "blocking",
            "testable detail",
            "verdicts",
            "patches",
            "prose outside the JSON",
            "identical replies across rounds are a defect",
            "Re-filing a carried finding is forbidden",
        ] {
            assert!(rendered.contains(rule), "missing {rule}");
        }
    }

    #[test]
    fn spec_member_carried_summary_preserves_paths_and_decimals() {
        let detail = "wake_delivery.rs uses a 3.5 second timeout. A later sentence.";
        assert_eq!(
            spec_member_first_sentence(detail),
            "wake_delivery.rs uses a 3.5 second timeout."
        );
        let finding = SpecFinding {
            id: None,
            category: SpecFindingCategory::Doneness,
            detail: detail.to_string(),
            blocking: true,
            section: Some("design".to_string()),
            evidence_need: None,
        };
        let prompt = render_spec_member_package(
            &member_diet_document("Design."),
            None,
            &[],
            "evidence",
            Some((3, &[finding])),
            4,
            8,
        );
        assert!(prompt
            .contains("r3#0 | doneness | design | wake_delivery.rs uses a 3.5 second timeout."));
        assert!(!prompt.contains("A later sentence."));
        assert_eq!(
            spec_member_first_sentence("é.rs costs 1.5"),
            "é.rs costs 1.5"
        );
        assert_eq!(spec_member_first_sentence("Done."), "Done.");
    }

    fn member_diet_document(body: &str) -> SpecDocument {
        SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                ("design".to_string(), body.to_string()),
                ("interfaces".to_string(), "Stable interface.".to_string()),
                (
                    "open_questions".to_string(),
                    "Obsolete question?".to_string(),
                ),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        }
    }

    fn member_diet_ruling(id: &str) -> SpecNormativeRuling {
        SpecNormativeRuling {
            id: id.to_string(),
            question: "design".to_string(),
            answer: "Use new design.\nKeep | safe.".to_string(),
            round_index: Some(2),
            recorded_at_ms: Some(42),
            cited_sections: Some(BTreeSet::from(["design".to_string()])),
        }
    }

    #[test]
    fn spec_member_package_order_and_fold() {
        let document = member_diet_document("New design.");
        let previous = member_diet_document("Superseded design.");
        let finding = SpecFinding {
            id: None,
            category: SpecFindingCategory::Coherence,
            detail: "Existing contradiction. Extra detail.".to_string(),
            blocking: true,
            section: Some("design".to_string()),
            evidence_need: None,
        };
        let prompt = render_spec_member_package(
            &document,
            Some(&previous),
            &[member_diet_ruling("chair-7")],
            "(repo, src/lib.rs) L1-L3\nsource",
            Some((3, &[finding])),
            4,
            8,
        );
        // The round-specific block (round line, delta, carried findings, schema) is
        // last, so a later round can append to this prompt without editing it.
        let ordered = [
            "# Specification",
            "## design",
            "[rulings: chair-7]",
            "RULINGS IN FORCE",
            "EVIDENCE PACKAGE",
            "ROUND 4 of 8",
            "ROUND DELTA",
            "CARRIED FINDINGS",
            "schema:",
        ];
        let positions = ordered.map(|text| {
            prompt
                .find(text)
                .unwrap_or_else(|| panic!("missing {text}: {prompt}"))
        });
        assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(prompt.contains(&format!(
            "- design | previous {}",
            sha256_bytes(b"Superseded design.")
        )));
        assert!(!prompt.contains("- interfaces | previous"));
        assert!(prompt.contains("chair-7 | design | Use new design. Keep \\| safe."));
        assert!(prompt.contains("r3#0 | coherence | design | Existing contradiction."));
        assert!(!prompt.contains("Extra detail."));
        assert!(!prompt.contains("Superseded design."));
        assert!(prompt.contains("## interfaces\n\nStable interface."));
    }

    #[test]
    fn spec_member_package_has_only_compact_schema_and_no_obsolete_policy() {
        let prompt = render_spec_member_package(
            &member_diet_document("Native **Markdown**."),
            None,
            &[],
            "evidence",
            None,
            0,
            4,
        );
        for forbidden in [
            "SPEC MEMBER REPLY SCHEMA",
            "CLARIFIED DRAFT RECORD",
            "CLARIFICATIONS",
            "open_questions",
            "Obsolete question",
            "source_markdown",
            "Do not return",
            "substance_theater:",
            "Return exactly",
        ] {
            assert!(
                !prompt.contains(forbidden),
                "obsolete package field {forbidden}"
            );
        }
        assert!(prompt.contains("ROUND DELTA\nfirst round"));
        assert!(prompt.contains("## design\n\nNative **Markdown**."));
        let suffix = prompt.split("\n\nschema:").nth(1).unwrap();
        assert_eq!(suffix.lines().count(), 3);
        assert_eq!(suffix, " \"spec-member-reply-v1\"\nfindings: [{id, category, section, blocking, detail, question, where}], every key on every finding (id, question and where may be null)\nproposed_sections: [{section, body: replacement Markdown}]; summary: string");
    }

    #[test]
    fn spec_member_package_byte_stability() {
        let document = member_diet_document("Design.");
        let a = member_diet_ruling("a");
        let mut z = member_diet_ruling("z");
        z.recorded_at_ms = Some(123456789);
        let first = render_spec_member_package(
            &document,
            Some(&document),
            &[z.clone(), a.clone()],
            "evidence",
            None,
            4,
            8,
        );
        z.recorded_at_ms = Some(987654321);
        let second =
            render_spec_member_package(&document, Some(&document), &[a, z], "evidence", None, 5, 8);
        assert_eq!(first.replacen("ROUND 4 of 8", "ROUND 5 of 8", 1), second);
        assert!(!first.contains("123456789"));
        assert!(first.contains("[rulings: a, z]"));
        assert!(first.contains("ROUND DELTA\nunchanged"));
    }

    #[test]
    fn spec_member_verdict_fanout_preserves_existing_contract() {
        let rt = runtime();
        let id = "ct_spec_verdict_contract";
        create_test_campaign(&rt, id, now_ms());
        // A valid spec beside the verdict fixture makes accidental spec routing
        // reach the renderer instead of failing early on missing draft data.
        std::fs::write(rt.core_ctx.project_root.join("routing-spec.md"), "---\nintent: Routing fixture\n---\n\n## glossary\n\nTerms.\n\n## design\n\nDesign.\n\n## interfaces\n\nAPI.\n\n## constraints\n\nConstraints.\n\n## acceptance_criteria\n\nTest it.\n\n## non_goals\n\nNone.\n\n## open_assumptions\n\nNone.\n").unwrap();
        let draft = validate_spec_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            "routing-spec.md",
            None,
        )
        .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET spec_draft_path=?2,spec_draft_digest=?3,spec_document_json=?4 WHERE campaign_id=?1", rusqlite::params![id, draft.path, draft.digest, serde_json::to_string(&spec_document_from_draft(&draft)).unwrap()]).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0 WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            snapshot.consult.role,
            None,
            Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
            false,
        )
        .unwrap();
        snapshot.consult.kind = ConsultKind::Verdict;
        snapshot.consult.phase = ConsultPhase::Fanout.into();
        snapshot.consult.round = 0;
        snapshot.panel_round = Some(PanelRoundRecord {
            round: 0,
            panel_json: "[]".to_string(),
            runner_up_json: "[]".to_string(),
            admission_snapshot_ref: "test".to_string(),
            evidence_watermark: 0,
            shortfall_json: None,
            selection_meta_json: None,
        });
        let member = PanelMember {
            seat_variant: None,
            context_window: None,
            route_key: "test-provider/test-model".to_string(),
            prompt_params: json!({}),
            family: None,
            temperature: None,
            max_output_tokens: None,
        };
        let rendered =
            render_consult_member_view(&snapshot.consult, &[], 0, &rt.core_ctx.project_root);
        let expected = member_consult_prompt(
            &snapshot.consult.prompt_json,
            snapshot.consult.panel_context.as_deref(),
            &rendered.package,
            &rendered.correction_digest,
            0,
            false,
        );
        let attempt = futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            0,
            &member,
            None,
            1,
            false,
        ))
        .expect("fixture catalog is ready")
        .unwrap();
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        assert_eq!(
            payload["system"],
            crate::persona::role::fixture_material("athena.panel_member").fixed_prefix()
        );
        assert_eq!(payload["prompt"], expected);
        assert!(!payload["prompt"]
            .as_str()
            .unwrap()
            .starts_with("ROUND 0 of"));
    }

    /// One signature evidence unit whose body is `text`, stored at `seq`.
    fn seat_prompt_signature_unit(
        seq: i64,
        symbol: &str,
        text: &str,
        supersedes: &[&str],
    ) -> prefrontal_core::evidence::types::EvidenceUnit {
        prefrontal_core::evidence::types::EvidenceUnit {
            id: format!("ev-{seq}"),
            payload: prefrontal_core::evidence::types::EvidencePayload::Signature(
                prefrontal_core::evidence::types::SignatureEvidence {
                    symbol: symbol.to_string(),
                    symbol_kind: "function".to_string(),
                    path: format!("src/{symbol}.rs"),
                    start_line: 1,
                    end_line: 3,
                    container_chain: Vec::new(),
                    text: text.to_string(),
                },
            ),
            source: prefrontal_core::evidence::types::EvidenceSource {
                tool: "aft_zoom".to_string(),
                args: json!({ "symbol": symbol }),
            },
            gathered_at_git_head: "abc123".to_string(),
            supersedes: supersedes.iter().map(|id| id.to_string()).collect(),
        }
    }

    fn seat_prompt_insert_unit(
        rt: &ManagerRuntime,
        id: &str,
        seq: i64,
        unit: &prefrontal_core::evidence::types::EvidenceUnit,
    ) {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at) VALUES (?1,?2,?3,?4,?5,'test',?2,?6)",
            rusqlite::params![id, unit.id, seq, unit.kind(), serde_json::to_string(unit).unwrap(), now_ms()],
        ).unwrap();
    }

    /// Seat round `round` with `member` and evidence through `watermark`, and move
    /// the consult to that round's fanout.
    fn seat_prompt_open_round(
        rt: &ManagerRuntime,
        id: &str,
        round: i64,
        watermark: i64,
        member: &PanelMember,
    ) {
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at) VALUES (?1,?2,?3,'[]','test-admission',?4,NULL,'{}',?5)",
            rusqlite::params![id, round, serde_json::to_string(&vec![Some(member.clone())]).unwrap(), watermark, now_ms()],
        ).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=?2 WHERE consult_id=?1",
            rusqlite::params![id, round],
        )
        .unwrap();
    }

    /// Prepare slot 0's member attempt for the consult's current round, the way the
    /// fanout driver does, and return its sent prompt and its recorded prompt layout.
    fn seat_prompt_prepare(
        rt: &ManagerRuntime,
        id: &str,
        member: &PanelMember,
        verdict: bool,
    ) -> (String, Value) {
        let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            snapshot.consult.role,
            None,
            Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
            false,
        )
        .unwrap();
        if verdict {
            snapshot.consult.kind = ConsultKind::Verdict;
        }
        let attempt = futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
            Arc::new(rt.clone()).owned_campaign_ports(),
            &snapshot,
            0,
            member,
            None,
            1,
            true,
        ))
        .expect("fixture catalog is ready")
        .unwrap();
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        (
            payload["prompt"].as_str().unwrap().to_string(),
            context["prompt_layout"].clone(),
        )
    }

    fn seat_prompt_member(
        context_window: Option<u64>,
        max_output_tokens: Option<u64>,
    ) -> PanelMember {
        PanelMember {
            seat_variant: None,
            context_window,
            route_key: "test-provider/test-model".to_string(),
            prompt_params: json!({}),
            family: None,
            temperature: None,
            max_output_tokens,
        }
    }

    const PANEL_CONTEXT_TEST_TEXT: &str = "A: deferred purge must respect re-enrollment.\nF: a CAS index must belong to its protected union.";
    const PANEL_CONTEXT_TEST_QUESTION: &str = "Judge findings A and F by letter.";

    fn seed_panel_context_consult(rt: &ManagerRuntime, id: &str) {
        create_test_campaign(rt, id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        // Store context in panel_context; prompt_json contains only the question.
        conn.execute(
            "UPDATE consult SET prompt_json=?2,panel_context=?3 WHERE consult_id=?1",
            rusqlite::params![
                id,
                json!({"prompt": PANEL_CONTEXT_TEST_QUESTION}).to_string(),
                PANEL_CONTEXT_TEST_TEXT
            ],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET panel_context=?2,spec_document_json=?3 WHERE campaign_id=?1",
            rusqlite::params![
                id,
                PANEL_CONTEXT_TEST_TEXT,
                json!({"schema": 1, "sections": {"intent": PANEL_CONTEXT_TEST_QUESTION}})
                    .to_string()
            ],
        )
        .unwrap();
    }

    #[test]
    fn consult_gather_prompt_includes_panel_context_before_question() {
        let rt = runtime();
        let id = "ct_gather_panel_context";
        seed_panel_context_consult(&rt, id);
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        assert!(!consult.prompt_json.contains("panelContext"));
        let prompt = gather_consult_prompt_for(&consult);
        assert!(
            prompt.starts_with(&format!(
                "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
            )),
            "{prompt}"
        );
        assert!(
            prompt.find(PANEL_CONTEXT_TEST_TEXT).unwrap()
                < prompt.find(PANEL_CONTEXT_TEST_QUESTION).unwrap()
        );
        assert!(
            prompt.contains("Labels and terms defined in this context are defined for the request")
        );
    }

    #[test]
    fn consult_member_prompt_includes_panel_context_and_keeps_round_prefix() {
        let rt = runtime();
        let id = "ct_member_panel_context";
        seed_panel_context_consult(&rt, id);
        let member = seat_prompt_member(None, None);
        seat_prompt_open_round(&rt, id, 1, 0, &member);
        let (round1, layout1) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout1["mode"], "full");
        assert!(
            round1.starts_with(&format!(
                "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
            )),
            "{round1}"
        );
        assert!(round1.find(PANEL_CONTEXT_TEST_TEXT).unwrap() < round1.find("REQUEST\n").unwrap());
        assert!(round1.contains(PANEL_CONTEXT_TEST_QUESTION));
        assert!(round1.find(PANEL_CONTEXT_TEST_TEXT).unwrap() < round1.find("ROUND 1 ").unwrap());

        seat_prompt_open_round(&rt, id, 2, 0, &member);
        let (round2, layout2) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout2["mode"], "append_only", "{layout2}");
        assert_eq!(&round2.as_bytes()[..round1.len()], round1.as_bytes());
        assert_eq!(round2.matches("Caller-supplied context\n").count(), 1);
        assert!(!round2[round1.len()..].contains(PANEL_CONTEXT_TEST_TEXT));
    }

    #[test]
    fn consult_synthesizer_prompt_includes_panel_context_before_question() {
        let rt = runtime();
        let id = "ct_synthesizer_panel_context";
        seed_panel_context_consult(&rt, id);
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        let prompt = synthesizer_consult_prompt(&consult, "HEADER", &json!({}));
        assert!(
            prompt.starts_with(&format!(
                "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
            )),
            "{prompt}"
        );
        assert!(prompt.find(PANEL_CONTEXT_TEST_TEXT).unwrap() < prompt.find("REQUEST\n").unwrap());
        assert!(prompt.contains(&format!(
            "REQUEST\n{PANEL_CONTEXT_TEST_QUESTION}\n\nEVIDENCE PACKAGE HEADER\nHEADER"
        )));
        assert!(prompt.contains("MECHANICAL ASSESSMENT\n"));
    }

    #[test]
    fn empty_panel_context_preserves_consult_prompt_bytes() {
        let rt = runtime();
        let id = "ct_empty_panel_context";
        seed_panel_context_consult(&rt, id);
        let mut consult = rt.store.get_consult(id).unwrap().unwrap();
        consult.panel_context = None;
        let gather = gather_consult_prompt_for(&consult);
        assert_eq!(gather, format!("Gather source-backed repository context for this request. Do not answer the request; explore, then reply with the single JSON object described in your instructions. Request: {PANEL_CONTEXT_TEST_QUESTION}"));
        let synthesis = synthesizer_consult_prompt(&consult, "HEADER", &json!({}));
        assert_eq!(
            synthesis,
            format!(
                "EVIDENCE PACKAGE HEADER\nHEADER\n\nMECHANICAL ASSESSMENT\n{}",
                render_mechanical_assessment(&json!({}))
            )
        );
        let member =
            member_consult_prompt(&consult.prompt_json, None, "PACKAGE", "DIGEST", 1, false);
        assert_eq!(member, format!("REQUEST\n{PANEL_CONTEXT_TEST_QUESTION}\n\nEVIDENCE PACKAGE\nPACKAGE\n\nCORRECTION DIGEST\nDIGEST\n\nROUND 1 (the last ROUND block in this prompt is the one in force)\nverdict_status is final, abstain, or need_more_context (with typed requests[])."));
        for context in ["", " \n\t\r "] {
            consult.panel_context = Some(context.to_string());
            assert_eq!(gather_consult_prompt_for(&consult), gather);
            assert_eq!(
                synthesizer_consult_prompt(&consult, "HEADER", &json!({})),
                synthesis
            );
            assert_eq!(
                member_consult_prompt(
                    &consult.prompt_json,
                    consult.panel_context.as_deref(),
                    "PACKAGE",
                    "DIGEST",
                    1,
                    false
                ),
                member
            );
        }
    }

    #[test]
    fn spec_seat_and_aggregator_prompts_include_stable_panel_context() {
        let rt = runtime();
        let id = "ct_spec_panel_context";
        seed_panel_context_consult(&rt, id);
        let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let mut campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let member = spec_member_prompt(&snapshot, &campaign, "EVIDENCE", 1).unwrap();
        assert!(
            member.starts_with(&format!(
                "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
            )),
            "{member}"
        );
        assert!(
            member.find(PANEL_CONTEXT_TEST_TEXT).unwrap() < member.find("# Specification").unwrap()
        );
        let aggregator =
            spec_aggregator_prompt_messages(&snapshot, &campaign, &[], &[], None, &[]).unwrap();
        assert!(aggregator.invariant.starts_with(&format!(
            "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
        )));
        assert!(!aggregator.volatile.contains(PANEL_CONTEXT_TEST_TEXT));
        snapshot.consult.round = 2;
        let second =
            spec_aggregator_prompt_messages(&snapshot, &campaign, &[], &[], None, &[]).unwrap();
        assert_eq!(aggregator.invariant, second.invariant);
        let mint = spec_mint_only_aggregator_prompt(&campaign).unwrap();
        assert!(mint.starts_with(&format!(
            "Caller-supplied context\n{PANEL_CONTEXT_TEST_TEXT}\n\n"
        )));

        campaign.panel_context = None;
        let plain_member = spec_member_prompt(&snapshot, &campaign, "EVIDENCE", 1).unwrap();
        let plain_aggregator =
            spec_aggregator_prompt(&snapshot, &campaign, &[], &[], None, &[]).unwrap();
        let plain_mint = spec_mint_only_aggregator_prompt(&campaign).unwrap();
        for context in ["", " \n\t\r "] {
            campaign.panel_context = Some(context.to_string());
            assert_eq!(
                spec_member_prompt(&snapshot, &campaign, "EVIDENCE", 1).unwrap(),
                plain_member
            );
            assert_eq!(
                spec_aggregator_prompt(&snapshot, &campaign, &[], &[], None, &[]).unwrap(),
                plain_aggregator
            );
            assert_eq!(
                spec_mint_only_aggregator_prompt(&campaign).unwrap(),
                plain_mint
            );
        }
    }

    /// An Athena seat over three rounds (evidence and a correction land after round
    /// 0; round 2 is EVALUATE's forced-final round) is sent one growing prompt:
    /// every round's prompt starts with the previous round's prompt byte for byte.
    #[test]
    fn consult_athena_seat_prompts_are_append_only_across_rounds() {
        let rt = runtime();
        let id = "ct_athena_append_only_seat";
        create_test_campaign(&rt, id, now_ms());
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "parse", "fn parse(text: &str)", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 2, &member);
        let (round0, layout0) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout0["mode"], "full");
        assert!(round0.starts_with("REQUEST\n"), "{round0}");
        assert!(round0.ends_with("ROUND 0 (the last ROUND block in this prompt is the one in force)\nverdict_status is final, abstain, or need_more_context (with typed requests[])."), "{round0}");

        // Round 1: a new unit, and a correction that replaces ev-1.
        seat_prompt_insert_unit(
            &rt,
            id,
            3,
            &seat_prompt_signature_unit(3, "save", "fn save(config: &Config)", &[]),
        );
        seat_prompt_insert_unit(
            &rt,
            id,
            4,
            &seat_prompt_signature_unit(4, "load", "fn load(path: &Path) -> Config", &["ev-1"]),
        );
        seat_prompt_open_round(&rt, id, 1, 4, &member);
        let (round1, layout1) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout1["mode"], "append_only", "{layout1}");
        assert!(
            round1.starts_with(&round0),
            "round 1 must start with round 0's prompt byte for byte"
        );
        let appended = &round1[round0.len()..];
        assert!(
            appended.contains("### Increment through ev-4"),
            "{appended}"
        );
        assert!(appended.contains("fn save(config: &Config)"), "{appended}");
        assert!(appended.contains("`ev-4` supersedes `ev-1`"), "{appended}");
        assert!(
            appended.contains("fn load(path: &Path) -> Config"),
            "{appended}"
        );
        assert!(
            round0.contains("fn load() -> Config"),
            "the corrected unit stays in round 0's unchanged text"
        );
        assert!(
            !round0.contains("Increment through"),
            "round 0 carries no increment"
        );

        // Round 2: nothing new, and EVALUATE's round cap makes it forced-final.
        seat_prompt_open_round(&rt, id, 2, 4, &member);
        let (round2, layout2) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout2["mode"], "append_only", "{layout2}");
        assert!(
            round2.starts_with(&round1),
            "the forced-final round must start with round 1's prompt byte for byte"
        );
        assert!(round2.ends_with("ROUND 2 (the last ROUND block in this prompt is the one in force)\nThis is the forced-final round: verdict_status must be final or abstain; the module stamps forced_final."), "{round2}");
        assert!(
            !round2[round1.len()..].contains("EVIDENCE INCREMENT"),
            "no evidence was added in round 2"
        );
    }

    fn seed_spec_seat_prompt_campaign(rt: &ManagerRuntime, id: &str) -> SpecDocument {
        create_test_campaign(rt, id, now_ms());
        std::fs::write(rt.core_ctx.project_root.join("append-spec.md"), "---\nintent: Append fixture\n---\n\n## glossary\n\nTerms.\n\n## design\n\nDesign v1.\n\n## interfaces\n\nAPI.\n\n## constraints\n\nConstraints.\n\n## acceptance_criteria\n\nTest it.\n\n## non_goals\n\nNone.\n\n## open_assumptions\n\nNone.\n").unwrap();
        let draft = validate_spec_draft(
            &rt.core_ctx.project_root.to_string_lossy(),
            "append-spec.md",
            None,
        )
        .unwrap();
        let document = spec_document_from_draft(&draft);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET spec_draft_path=?2,spec_draft_digest=?3,spec_document_json=?4,spec_round_cap=4,spec_rounds_used=0 WHERE campaign_id=?1",
            rusqlite::params![id, draft.path, draft.digest, serde_json::to_string(&document).unwrap()],
        ).unwrap();
        document
    }

    #[tokio::test]
    async fn fanout_visit_preserves_spec_and_verdict_seat_prompts() {
        let rt = runtime();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let members = vec![Some(seat_prompt_member(Some(32_000), Some(4_000))); 3];
        for (id, spec, pinned) in [
            ("ct_visit_spec", true, false),
            ("ct_visit_spec_pin", true, true),
            ("ct_visit_verdict", false, false),
            ("ct_visit_verdict_pin", false, true),
        ] {
            if spec {
                seed_spec_seat_prompt_campaign(&rt, id);
            } else {
                create_test_campaign(&rt, id, now_ms());
            }
            seat_prompt_insert_unit(
                &rt,
                id,
                1,
                &seat_prompt_signature_unit(1, "visible", "fn at_watermark()", &[]),
            );
            seat_prompt_insert_unit(
                &rt,
                id,
                2,
                &seat_prompt_signature_unit(2, "latest", "fn after_watermark()", &["ev-1"]),
            );
            seat_prompt_open_round(&rt, id, 0, 1, members[0].as_ref().unwrap());
            conn.execute(
                "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1",
                rusqlite::params![id, serde_json::to_string(&members).unwrap()],
            )
            .unwrap();
            conn.execute(
                "UPDATE consult SET consult_kind=?2, evidence_ref=?3 WHERE consult_id=?1",
                rusqlite::params![
                    id,
                    if spec { "spec" } else { "verdict" },
                    pinned.then_some("fixture-pin")
                ],
            )
            .unwrap();
            conn.execute("UPDATE consult_evidence SET superseded_by='ev-2' WHERE consult_id=?1 AND unit_seq=1", [id]).unwrap();
            let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            snapshot.plan_view =
                prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
                    snapshot.consult.role,
                    None,
                    Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
                    false,
                )
                .unwrap();

            // Preparing each seat independently gives the reference prompt. Remove
            // those attempts so the driver must prepare and persist all seats again.
            let mut expected = BTreeMap::new();
            for (slot, member) in members.iter().flatten().enumerate() {
                let submit = spec || rt.campaign.panel_runner_supports_submit(member).await;
                let attempt = rt
                    .campaign
                    .prepare_member_attempt(
                        rt.owned_campaign_ports(),
                        &snapshot,
                        slot,
                        member,
                        None,
                        1,
                        submit,
                    )
                    .await
                    .unwrap();
                let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
                let prompt = payload["prompt"].as_str().unwrap().to_string();
                assert!(prompt.contains("fn at_watermark()"), "{id}: {prompt}");
                assert!(!prompt.contains("fn after_watermark()"), "{id}: {prompt}");
                assert_eq!(
                    prompt.contains("pinned_git_objects"),
                    !spec && pinned,
                    "{id}: {prompt}"
                );
                expected.insert(attempt.subject_key, prompt);
            }
            assert_eq!(
                conn.execute("DELETE FROM llm_attempt WHERE consult_id=?1", [id])
                    .unwrap(),
                members.len()
            );
            if spec && pinned {
                // This row is outside the seated view. Returning it from even an
                // undecoded latest-evidence query fails on the non-text column.
                conn.execute("UPDATE consult_evidence SET unit_json=x'FF' WHERE consult_id=?1 AND unit_seq=2", [id]).unwrap();
                assert!(rt.store.list_consult_evidence(id, None).is_err());
            }
            let ports = rt.owned_campaign_ports();
            let history_reads = rt.store.spec_seat_history_reads_for_test();
            if spec {
                rt.campaign
                    .spec_runtime_spec_drive_fanout_seam(ports, &snapshot)
                    .await
                    .unwrap();
            } else {
                rt.campaign
                    .consult_runtime_drive_consult_fanout(ports, &snapshot)
                    .await
                    .unwrap();
            }
            assert_eq!(
                rt.store.spec_seat_history_reads_for_test() - history_reads,
                usize::from(spec),
                "{id}"
            );
            let visit_watermark = snapshot.panel_round.as_ref().unwrap().evidence_watermark;
            let actual: BTreeMap<_, _> = rt
                .store
                .get_consult_snapshot(id)
                .unwrap()
                .unwrap()
                .attempts
                .into_iter()
                .map(|attempt| {
                    assert_eq!(attempt.input_evidence_watermark, visit_watermark, "{id}");
                    let stored_payload = rt
                        .store
                        .get_llm_attempt_payload(&attempt.attempt_id)
                        .unwrap()
                        .unwrap();
                    let payload: Value = serde_json::from_str(&stored_payload).unwrap();
                    (
                        attempt.subject_key,
                        payload["prompt"].as_str().unwrap().to_string(),
                    )
                })
                .collect();
            assert_eq!(expected, actual, "{id}");
        }
    }

    #[tokio::test]
    async fn spec_fanout_shares_later_round_history_and_refreshes_next_visit() {
        let rt = runtime();
        rt.campaign.consult.use_manual_drives_for_test();
        let id = "ct_visit_spec_later_round";
        let document = seed_spec_seat_prompt_campaign(&rt, id);
        let member = seat_prompt_member(Some(32_000), Some(4_000));
        let prior_member = PanelMember {
            route_key: "test-provider/replaced-model".into(),
            ..member.clone()
        };
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let with_plan = |mut snapshot: prefrontal_core::consult::types::ConsultSnapshot| {
            snapshot.plan_view =
                prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
                    snapshot.consult.role,
                    None,
                    Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
                    false,
                )
                .unwrap();
            snapshot
        };
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at)
             VALUES (?1,0,'{}','[]',?2,'{}','{}',?3)",
            rusqlite::params![id, json!({"design": "Accepted design."}).to_string(), now_ms()],
        ).unwrap();
        let accepted = BTreeMap::from([("design".to_string(), "Accepted design.".to_string())]);
        let folded = document.accrete(&accepted);
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![id, serde_json::to_string(&folded).unwrap()],
        )
        .unwrap();
        seat_prompt_open_round(&rt, id, 1, 0, &member);
        let previous = with_plan(rt.store.get_consult_snapshot(id).unwrap().unwrap());
        let mut previous_prompts = Vec::new();
        for (slot, prior) in [&member, &prior_member].into_iter().enumerate() {
            let attempt = rt
                .campaign
                .prepare_member_attempt(
                    rt.owned_campaign_ports(),
                    &previous,
                    slot,
                    prior,
                    None,
                    1,
                    true,
                )
                .await
                .unwrap();
            previous_prompts.push(
                seat_session_payload(&attempt)["prompt"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }

        let finding = json!([{"category":"coherence","section":"design","blocking":true,"detail":"A carried finding."}]);
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at)
             VALUES (?1,1,'{}',?2,'{}','{}','{}',?3)",
            rusqlite::params![id, finding.to_string(), now_ms()],
        ).unwrap();
        seat_prompt_open_round(&rt, id, 2, 0, &member);
        conn.execute(
            "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1 AND round=2",
            rusqlite::params![id, serde_json::to_string(&vec![Some(&member); 3]).unwrap()],
        )
        .unwrap();

        let snapshot = with_plan(rt.store.get_consult_snapshot(id).unwrap().unwrap());
        let mut independent = Vec::new();
        for slot in 0..3 {
            let attempt = rt
                .campaign
                .prepare_member_attempt(
                    rt.owned_campaign_ports(),
                    &snapshot,
                    slot,
                    &member,
                    None,
                    1,
                    true,
                )
                .await
                .unwrap();
            independent.push(
                seat_session_payload(&attempt)["prompt"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
        assert_eq!(
            conn.execute(
                "DELETE FROM llm_attempt WHERE consult_id=?1 AND round=2",
                [id]
            )
            .unwrap(),
            3
        );
        let history_reads = rt.store.spec_seat_history_reads_for_test();
        rt.campaign
            .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
        assert_eq!(
            rt.store.spec_seat_history_reads_for_test() - history_reads,
            1
        );
        let payload = |attempt: &LlmAttemptRecord| {
            let body = rt
                .store
                .get_llm_attempt_payload(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            serde_json::from_str::<Value>(&body).unwrap()["prompt"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let current_seats = || {
            let mut attempts = rt.store.get_consult_snapshot(id).unwrap().unwrap().attempts;
            attempts.retain(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round == 2);
            attempts.sort_by(|a, b| a.subject_key.cmp(&b.subject_key));
            attempts
        };
        let seats = current_seats();
        assert_eq!(seats.len(), 3);
        for (slot, seat) in seats.iter().enumerate() {
            assert!(seat.subject_key.starts_with(&format!("slot{slot}:")));
            let prompt = payload(seat);
            assert_eq!(prompt, independent[slot]);
            assert!(prompt.contains("A carried finding."));
            if let Some(previous) = previous_prompts.get(slot) {
                let delta = prompt
                    .strip_prefix(previous)
                    .expect("prompt must append to that slot's prior bytes");
                assert!(
                    !delta.contains("Accepted design."),
                    "the accepted text is already in the prior-round document"
                );
            } else {
                assert!(
                    prompt.contains("Accepted design."),
                    "the new seat sees the current full document"
                );
            }
        }
        assert_eq!(seat_session_layout(&seats[1])["rule"], "replacement_seat");

        // A new visit prepares just the missing seat against the updated ledger.
        rt.store
            .insert_spec_decision(&InsertSpecDecisionInput {
                campaign_id: id.into(),
                round_index: 2,
                kind: SpecDecisionKind::SuppliedRuling,
                verdict: None,
                trigger: Some(json!({"provenance":"answer_time"}).to_string()),
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: "A new durable owner ruling.".into(),
                actor: "owner".into(),
                created_at_ms: now_ms(),
            })
            .unwrap();
        conn.execute(
            "DELETE FROM llm_attempt WHERE attempt_id=?1",
            [&seats[2].attempt_id],
        )
        .unwrap();
        let next = with_plan(rt.store.get_consult_snapshot(id).unwrap().unwrap());
        rt.campaign
            .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &next)
            .await
            .unwrap();
        assert_eq!(
            rt.store.spec_seat_history_reads_for_test() - history_reads,
            2
        );
        let seats = current_seats();
        assert_eq!(seats.len(), 3);
        assert!(!payload(&seats[0]).contains("A new durable owner ruling."));
        assert!(payload(&seats[2]).contains("A new durable owner ruling."));
    }

    /// A spec seat that runs three rounds appends each round to its previous prompt:
    /// a revised section arrives as a new version naming the one it replaces.
    #[test]
    fn spec_seat_prompts_are_append_only_across_rounds() {
        let rt = runtime();
        let id = "ct_spec_append_only_seat";
        let document = seed_spec_seat_prompt_campaign(&rt, id);
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let (round0, layout0) = seat_prompt_prepare(&rt, id, &member, false);
        assert_eq!(layout0["mode"], "full");
        assert!(round0.starts_with("# Specification"), "{round0}");
        assert!(round0.contains("ROUND 0 of 4 (the last ROUND block in this prompt is the one in force)\n\nROUND DELTA\nfirst round"), "{round0}");

        // Round 0's merge accepted a new design; round 1 also gathered a correction.
        let finding = json!([{"category": "coherence", "section": "design", "blocking": true, "detail": "Design v1 contradicts the interface."}]);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,0,'{}',?2,?3,'{}','{}',?4)",
            rusqlite::params![id, finding.to_string(), json!({"design": "Design v2."}).to_string(), now_ms()],
        ).unwrap();
        let revised = document.accrete(&BTreeMap::from([(
            "design".to_string(),
            "Design v2.".to_string(),
        )]));
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_rounds_used=1 WHERE campaign_id=?1",
            rusqlite::params![id, serde_json::to_string(&revised).unwrap()],
        )
        .unwrap();
        drop(conn);
        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "load", "fn load(path: &Path) -> Config", &["ev-1"]),
        );
        seat_prompt_open_round(&rt, id, 1, 2, &member);
        let (round1, layout1) = seat_prompt_prepare(&rt, id, &member, false);
        assert_eq!(layout1["mode"], "append_only", "{layout1}");
        assert!(
            round1.starts_with(&round0),
            "round 1 must start with round 0's prompt byte for byte"
        );
        let appended = &round1[round0.len()..];
        assert!(appended.contains("## design (round 1 version; replaces every earlier `## design` above)\n\nDesign v2."), "{appended}");
        assert!(
            !appended.contains("## interfaces"),
            "unchanged sections are not repeated: {appended}"
        );
        assert!(
            !appended.contains("RULINGS IN FORCE"),
            "an unchanged rulings table is not repeated: {appended}"
        );
        assert!(appended.contains("`ev-2` supersedes `ev-1`"), "{appended}");
        assert!(appended.contains("ROUND 1 of 4"), "{appended}");
        assert!(
            appended.contains("r0#0 | coherence | design | Design v1 contradicts the interface."),
            "{appended}"
        );
        assert!(round0.contains("Design v1."), "round 0's text is unchanged");

        // Round 2: nothing changed; the seat still only appends its round block.
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,1,'{}','[]','{}','{}','{}',?2)",
            rusqlite::params![id, now_ms()],
        ).unwrap();
        drop(conn);
        seat_prompt_open_round(&rt, id, 2, 2, &member);
        let (round2, layout2) = seat_prompt_prepare(&rt, id, &member, false);
        assert_eq!(layout2["mode"], "append_only", "{layout2}");
        assert!(
            round2.starts_with(&round1),
            "round 2 must start with round 1's prompt byte for byte"
        );
        assert!(
            round2[round1.len()..].starts_with("\n\nROUND 2 of 4"),
            "{}",
            &round2[round1.len()..]
        );
    }

    #[test]
    fn spec_seat_recording_message_and_tools_follow_submit_mode() {
        let rt = runtime();
        // Spec seats do not wait for an install target or persona read.
        rt.persona.attach_catalog_consumer(Arc::new(
            crate::catalog_consumer::CatalogConsumer::new(
                Arc::new(crate::catalog_consumer::SubcCatalogWire::new(
                    rt.core_ctx.connection_file.clone(),
                    rt.core_ctx.project_root.clone(),
                )),
                crate::catalog_blob::BlobCache::for_database(&rt.core_ctx.sqlite_path),
            ),
        ));
        let id = "ct_spec_seat_submit_mode";
        seed_spec_seat_prompt_campaign(&rt, id);
        let member = seat_prompt_member(None, None);
        let prepare = |round, submit_tool| {
            seat_prompt_open_round(&rt, id, round, 0, &member);
            let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            snapshot.plan_view =
                prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
                    snapshot.consult.role,
                    None,
                    Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
                    false,
                )
                .unwrap();
            futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
                rt.owned_campaign_ports(),
                &snapshot,
                0,
                &member,
                None,
                1,
                submit_tool,
            ))
            .expect("fixture catalog is ready")
            .unwrap()
        };

        let submit = prepare(0, true);
        let submit_payload = seat_session_payload(&submit);
        let instruction =
            crate::persona::role::contract::spec::spec_member_recording_instruction(true);
        assert!(!instruction.is_empty());
        assert!(submit_payload["prompt"]
            .as_str()
            .unwrap()
            .ends_with(instruction));
        assert_eq!(
            submit_payload[crate::structured_output::SEND_FIELD]["mode"],
            "submit_tool"
        );
        assert!(seat_tool_names(&submit_payload).contains(&"record_finding"));
        let submit_context: Value =
            serde_json::from_str(submit.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(submit_context["seat_recording"], "record_finding");
        seat_session_mark_replied(&rt, &submit.attempt_id);

        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,0,'{}','[]','{}','{}','{}',?2)",
            rusqlite::params![id, now_ms()],
        ).unwrap();
        let text = prepare(1, false);
        let text_payload = seat_session_payload(&text);
        assert!(!text_payload["prompt"]
            .as_str()
            .unwrap()
            .contains(instruction));
        assert_eq!(text_payload["system"], submit_payload["system"]);
        assert!(text_payload
            .get(crate::structured_output::SEND_FIELD)
            .is_none());
        assert!(!seat_tool_names(&text_payload).contains(&"record_finding"));
        let text_context: Value =
            serde_json::from_str(text.registry_context_json.as_deref().unwrap()).unwrap();
        assert!(text_context.get("seat_recording").is_none());
        assert_ne!(text.session_id, submit.session_id);
    }

    /// When appending would overflow the seat's context budget, the round is rebuilt
    /// from the current state instead of truncated, and the attempt records why.
    #[test]
    fn consult_oversized_seat_append_falls_back_to_a_full_rebuild_and_records_it() {
        let rt = runtime();
        let id = "ct_athena_append_only_fallback";
        create_test_campaign(&rt, id, now_ms());
        // A 200k window with 64k of output leaves a 120k-token prompt budget.
        let member = seat_prompt_member(Some(200_000), Some(64_000));
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let (round0, _) = seat_prompt_prepare(&rt, id, &member, true);
        let oversized = "x".repeat(500_000);
        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "huge", &oversized, &[]),
        );
        seat_prompt_open_round(&rt, id, 1, 2, &member);
        let (round1, layout1) = seat_prompt_prepare(&rt, id, &member, true);
        assert_eq!(layout1["mode"], "append_only_fallback", "{layout1}");
        assert_eq!(layout1["reason"], "over_context_budget");
        assert_eq!(layout1["budget_tokens"], 120_000);
        assert_eq!(layout1["previous_prompt_bytes"], round0.len());
        assert!(
            layout1["append_prompt_tokens"].as_u64().unwrap() > 120_000,
            "{layout1}"
        );
        assert_eq!(layout1["prompt_bytes"], round1.len());
        assert!(
            !round1.starts_with(&round0),
            "the rebuild lays out the current state afresh"
        );
        assert!(round1.contains(&oversized), "nothing is truncated");
    }

    /// Prepare slot 0's member attempt for the consult's current round as a verdict
    /// seat, the way the fanout driver does, and return the stored attempt.
    fn seat_session_prepare(
        rt: &ManagerRuntime,
        id: &str,
        member: &PanelMember,
    ) -> LlmAttemptRecord {
        seat_session_prepare_with_submit_tool(rt, id, member, true)
    }

    fn seat_session_prepare_with_submit_tool(
        rt: &ManagerRuntime,
        id: &str,
        member: &PanelMember,
        submit_tool: bool,
    ) -> LlmAttemptRecord {
        let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            snapshot.consult.role,
            None,
            Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
            false,
        )
        .unwrap();
        snapshot.consult.kind = ConsultKind::Verdict;
        let attempt = futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
            Arc::new(rt.clone()).owned_campaign_ports(),
            &snapshot,
            0,
            member,
            None,
            1,
            submit_tool,
        ))
        .expect("fixture catalog is ready")
        .unwrap();
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    }

    /// Record that a seat round was sent and answered, as its harvest would.
    fn seat_session_mark_replied(rt: &ManagerRuntime, attempt_id: &str) {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE llm_attempt SET state='replied',sent_at=?2,settled_at=?2,usage_json=?3 WHERE attempt_id=?1",
            rusqlite::params![attempt_id, now_ms(), r#"{"input_tokens":900,"cached_input_tokens":0,"cache_write_tokens":900,"output_tokens":120,"reasoning_tokens":0}"#],
        ).unwrap();
    }

    fn seat_session_payload(attempt: &LlmAttemptRecord) -> Value {
        serde_json::from_str(&attempt.send_payload_json).unwrap()
    }

    fn seat_tool_names(payload: &Value) -> Vec<&str> {
        payload["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect()
    }

    fn seat_session_layout(attempt: &LlmAttemptRecord) -> Value {
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        context["prompt_layout"]["session"].clone()
    }

    /// A round that ran with an allowed module's hooks had a scope of its own, which
    /// ended with it. The next round opens a session with hooks again.
    #[test]
    fn seat_round_after_one_with_module_hooks_opens_its_own_session() {
        let rt = runtime();
        let id = "ct_seat_session_module_hooks";
        create_test_campaign(&rt, id, now_ms());
        let member = PanelMember {
            route_key: "anthropic/claude-test".to_string(),
            ..seat_prompt_member(None, None)
        };
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        assert!(rt
            .store
            .mark_attempt_for_module_hooks(&round0.attempt_id)
            .unwrap()
            .is_some());
        seat_session_mark_replied(&rt, &round0.attempt_id);
        assert!(rt
            .store
            .mark_attempt_for_module_hooks(&round0.attempt_id)
            .unwrap()
            .is_none());
        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "save", "fn save(config: &Config)", &[]),
        );
        seat_prompt_open_round(&rt, id, 1, 2, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        assert_ne!(round1.session_id, round0.session_id);
        assert_eq!(
            seat_session_layout(&round1)["rule"],
            "previous_session_had_module_hooks"
        );
        let context: Value =
            serde_json::from_str(round1.registry_context_json.as_deref().unwrap()).unwrap();
        assert!(context.get("repositorySession").is_none(), "{context}");
    }

    /// An Athena seat whose round 0 answered sends round 1 into round 0's Broca
    /// session, under a new send id, as a turn holding only what round 1 adds: the
    /// evidence increment, the round's correction digest and the round block. The
    /// system text and tools ride only on the session's first send, while the cache
    /// TTL and the conversation key repeat on every round.
    #[test]
    fn seat_round_one_continues_round_zero_session_with_only_the_new_material() {
        let rt = runtime();
        let id = "ct_seat_session_continues";
        create_test_campaign(&rt, id, now_ms());
        let member = PanelMember {
            route_key: "anthropic/claude-test".to_string(),
            ..seat_prompt_member(None, None)
        };
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        let payload0 = seat_session_payload(&round0);
        assert!(payload0["conversation_key"]
            .as_str()
            .is_some_and(|key| !key.is_empty()));
        assert_eq!(seat_session_layout(&round0)["rule"], "first_round");
        let prompt0 = payload0["prompt"].as_str().unwrap().to_string();
        assert!(prompt0.starts_with("REQUEST\n"), "{prompt0}");
        assert!(payload0["system"]
            .as_str()
            .is_some_and(|system| !system.is_empty()));
        assert_eq!(seat_tool_names(&payload0), ["record_claim"]);
        seat_session_mark_replied(&rt, &round0.attempt_id);

        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "save", "fn save(config: &Config)", &[]),
        );
        seat_prompt_open_round(&rt, id, 1, 2, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        let payload1 = seat_session_payload(&round1);
        assert_eq!(
            round1.session_id, round0.session_id,
            "round 1 goes into round 0's session"
        );
        assert_ne!(round1.send_id, round0.send_id);
        let layout1 = seat_session_layout(&round1);
        assert_eq!(layout1["mode"], "continue", "{layout1}");
        assert_eq!(layout1["continues_attempt_id"], round0.attempt_id);
        let message = payload1["prompt"].as_str().unwrap();
        assert!(
            !message.contains("REQUEST\n") && !message.contains("fn load() -> Config"),
            "round 0's prompt is not re-sent: {message}"
        );
        assert!(message.starts_with("EVIDENCE INCREMENT\n"), "{message}");
        assert!(message.contains("fn save(config: &Config)"), "{message}");
        assert!(message.contains("CORRECTION DIGEST (round 1)"), "{message}");
        assert!(
            message.ends_with(&crate::consult::seat_prompt::athena_round_block(1, false)),
            "{message}"
        );
        assert!(
            payload1.get("system").is_none() && payload1.get("tools").is_none(),
            "the session keeps its system text and tools: {payload1}"
        );
        for field in ["cache", "conversation_key", "model"] {
            assert_eq!(
                payload1[field], payload0[field],
                "{field} repeats on every round"
            );
        }
        assert_eq!(payload1["cache"]["ttl"], "1h");
        // The fresh-session form is kept beside the send for a retry: round 0's prompt
        // with this round's turn appended, and the session's system text and tools.
        let fresh = &payload1[crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY];
        assert_eq!(
            fresh["prompt"].as_str().unwrap(),
            format!("{prompt0}\n\n{message}")
        );
        assert_eq!(fresh["system"], payload0["system"]);
        assert_eq!(fresh["tools"], payload0["tools"]);
        assert_eq!(fresh["prior_reply_tokens"], 120);

        // Round 2 continues the same session again and appends to the whole prompt.
        seat_session_mark_replied(&rt, &round1.attempt_id);
        seat_prompt_open_round(&rt, id, 2, 2, &member);
        let round2 = seat_session_prepare(&rt, id, &member);
        let payload2 = seat_session_payload(&round2);
        assert_eq!(round2.session_id, round0.session_id);
        assert!(
            payload2["prompt"]
                .as_str()
                .unwrap()
                .starts_with("CORRECTION DIGEST (round 2)"),
            "{payload2}"
        );
        let fresh2 = payload2[crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY]["prompt"]
            .as_str()
            .unwrap();
        assert!(
            fresh2.starts_with(&format!("{prompt0}\n\n{message}\n\n")),
            "{fresh2}"
        );
        assert_eq!(
            payload2[crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY]["prior_reply_tokens"],
            240
        );
        assert!(payload2["prompt"]
            .as_str()
            .unwrap()
            .contains("forced-final round"));
        assert_eq!(
            payload2["conversation_key"], payload0["conversation_key"],
            "the forced-final send keeps the first round's affinity"
        );
        for payload in [&payload0, &payload1, &payload2] {
            assert!(payload.get("keep_warm").is_none(), "{payload}");
        }
    }

    /// A slot whose member changed model, or kept the model but changed variant, is a
    /// replacement seat: its round opens a fresh session with the slot's whole
    /// append-only prompt, the system text and the tools.
    #[test]
    fn replacement_seat_opens_a_fresh_session_with_the_full_prompt() {
        for (name, replacement) in [
            (
                "model",
                PanelMember {
                    route_key: "other-provider/other-model".to_string(),
                    ..seat_prompt_member(None, None)
                },
            ),
            (
                "variant",
                PanelMember {
                    prompt_params: json!({ "variant": "max" }),
                    ..seat_prompt_member(None, None)
                },
            ),
        ] {
            let rt = runtime();
            let id = format!("ct_seat_session_replacement_{name}");
            create_test_campaign(&rt, &id, now_ms());
            let member = seat_prompt_member(None, None);
            seat_prompt_insert_unit(
                &rt,
                &id,
                1,
                &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
            );
            seat_prompt_open_round(&rt, &id, 0, 1, &member);
            let round0 = seat_session_prepare(&rt, &id, &member);
            seat_session_mark_replied(&rt, &round0.attempt_id);
            let prompt0 = seat_session_payload(&round0)["prompt"]
                .as_str()
                .unwrap()
                .to_string();
            seat_prompt_open_round(&rt, &id, 1, 1, &replacement);
            let round1 = seat_session_prepare(&rt, &id, &replacement);
            let payload1 = seat_session_payload(&round1);
            assert_ne!(round1.session_id, round0.session_id, "{name}");
            assert_eq!(
                seat_session_layout(&round1),
                json!({ "mode": "fresh", "rule": "replacement_seat" }),
                "{name}"
            );
            assert!(
                payload1["prompt"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("{prompt0}\n\n")),
                "{name}: the fresh session gets the whole append-only prompt"
            );
            assert!(
                payload1["system"]
                    .as_str()
                    .is_some_and(|system| !system.is_empty()),
                "{name}"
            );
            assert_eq!(seat_tool_names(&payload1), ["record_claim"], "{name}");
            assert!(
                payload1
                    .get(crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY)
                    .is_none(),
                "{name}"
            );
        }
    }

    /// A seat whose next round would overflow its context budget rebuilds its prompt
    /// (the existing fallback) and sends it to a fresh session.
    #[test]
    fn over_budget_seat_opens_a_fresh_session_with_the_rebuilt_prompt() {
        let rt = runtime();
        let id = "ct_seat_session_over_budget";
        create_test_campaign(&rt, id, now_ms());
        let member = seat_prompt_member(Some(200_000), Some(64_000));
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        let oversized = "x".repeat(500_000);
        seat_prompt_insert_unit(
            &rt,
            id,
            2,
            &seat_prompt_signature_unit(2, "huge", &oversized, &[]),
        );
        seat_prompt_open_round(&rt, id, 1, 2, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        let payload1 = seat_session_payload(&round1);
        assert_ne!(round1.session_id, round0.session_id);
        assert_eq!(
            seat_session_layout(&round1),
            json!({ "mode": "fresh", "rule": "over_context_budget" })
        );
        let prompt1 = payload1["prompt"].as_str().unwrap();
        assert!(
            prompt1.starts_with("REQUEST\n") && prompt1.contains(&oversized),
            "the full rebuilt prompt is sent"
        );
        assert!(payload1["system"]
            .as_str()
            .is_some_and(|system| !system.is_empty()));
        assert_eq!(seat_tool_names(&payload1), ["record_claim"]);
    }

    /// When this round would be built with a system text other than the one the
    /// seat's session was opened with, the round opens a fresh session instead of
    /// sending a changed system text into the existing one.
    #[test]
    fn changed_system_text_forces_a_fresh_session() {
        let rt = runtime();
        let id = "ct_seat_session_system_changed";
        create_test_campaign(&rt, id, now_ms());
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        // The session was opened with an earlier revision of the role text.
        let mut stored = seat_session_payload(&round0);
        let current_system = stored["system"].as_str().unwrap().to_string();
        stored["system"] = json!(format!(
            "{current_system}\nAn earlier revision of the role."
        ));
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
                rusqlite::params![round0.attempt_id, stored.to_string()],
            )
            .unwrap();
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        let payload1 = seat_session_payload(&round1);
        assert_ne!(round1.session_id, round0.session_id);
        assert_eq!(
            seat_session_layout(&round1),
            json!({ "mode": "fresh", "rule": "system_text_changed" })
        );
        assert_eq!(payload1["system"].as_str(), Some(current_system.as_str()));
        assert!(payload1["prompt"]
            .as_str()
            .unwrap()
            .starts_with("REQUEST\n"));
    }

    /// A retry of a round that continued its seat's session (Broca refused the send,
    /// the session was gone, or the run left no answer) starts a fresh session with
    /// the whole append-only prompt, the system text and the tools.
    #[test]
    fn retry_of_a_continued_round_opens_a_fresh_session_with_the_full_prompt() {
        let rt = runtime();
        let id = "ct_seat_session_retry";
        create_test_campaign(&rt, id, now_ms());
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        assert_eq!(round1.session_id, round0.session_id);
        let fresh = seat_session_payload(&round1)
            [crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY]
            .clone();
        let refused = match rt
            .store
            .fail_llm_attempt_send(
                &round1.attempt_id,
                &json!({"code": "deterministic_send_rejection"}).to_string(),
                now_ms(),
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("the refused send fails the attempt"),
        };
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        let retry = rt
            .campaign
            .create_consult_successor(rt.campaign_ports(), &consult, &refused)
            .unwrap()
            .expect("a retry");
        let retry = rt
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        let payload = seat_session_payload(&retry);
        assert_ne!(retry.session_id, round0.session_id);
        assert_eq!(payload["prompt"], fresh["prompt"]);
        assert_eq!(payload["system"], fresh["system"]);
        assert_eq!(payload["tools"], fresh["tools"]);
        assert!(payload
            .get(crate::consult::seat_prompt::SEAT_FRESH_SESSION_KEY)
            .is_none());
        assert_eq!(
            seat_session_layout(&retry),
            json!({ "mode": "fresh", "rule": "continued_session_failed" })
        );
    }

    fn seat_session_assistant(text: &str) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".to_string(),
            parts: vec![CanonicalPart::Text {
                text: text.to_string(),
            }],
            created_at: now_ms(),
            completed_at: Some(now_ms()),
            seq: None,
            is_compaction: false,
            error: None,
        }
    }

    fn seat_session_verdict(narrative: &str) -> String {
        json!({ "based_on": "P1", "verdict_status": "final", "claims": [], "residual_gaps": [], "narrative": narrative }).to_string()
    }

    fn seat_session_run_result(
        run_id: &str,
        state: LlmRunnerLineageRunState,
        text: Option<&str>,
    ) -> crate::llm_runner_consumer::LlmRunnerRunResult {
        crate::llm_runner_consumer::LlmRunnerRunResult {
            spend_limit: None,
            usage: None,
            detail: None,
            context_ceiling: None,
            run_id: run_id.to_string(),
            state,
            reason: None,
            error: None,
            final_message: text.map(|text| crate::llm_runner_consumer::LlmRunnerFinalMessage {
                ordinal: 3,
                mid: "m3".to_string(),
                text: text.to_string(),
            }),
            structured_output: None,
            finish_member: None,
        }
    }

    /// Round 1 of a verdict seat was sent into round 0's session, then the process
    /// stopped before harvesting it. The session now holds both rounds' answers, round
    /// 0's first. Recovery's probe of the due attempt harvests round 1's own answer,
    /// read from the run round 1's send started, never round 0's.
    #[tokio::test]
    async fn fanout_visit_rechecks_the_named_ref_and_shares_successful_evidence_drift() {
        use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::campaign_root_git;
        use prefrontal_base::worktree::{git_command_count_for_test, repository_ref_sha};
        use prefrontal_campaign::gather_evidence::runtime::evidence_drift_context;
        use prefrontal_core::consult::evidence::evidence_record_to_unit;
        let rt = runtime();
        let root = &rt.core_ctx.project_root;
        let git = |args: &[&str]| campaign_root_git(root, args);
        git(&["init", "-q"]);
        let nested = root.join("src");
        std::fs::create_dir_all(&nested).unwrap();
        for path in ["renamed.rs", "söz.rs"] {
            std::fs::write(nested.join(path), "// pinned evidence\n").unwrap();
        }
        git(&["add", "src"]);
        git(&["commit", "-qm", "pin evidence"]);
        let pin = repository_ref_sha(root.to_str().unwrap(), "HEAD").unwrap();
        git(&["mv", "src/renamed.rs", "src/after.rs"]);
        git(&["commit", "-qm", "rename one citation"]);
        let renamed = repository_ref_sha(root.to_str().unwrap(), "HEAD").unwrap();
        std::fs::write(nested.join("söz.rs"), "// changed evidence\n").unwrap();
        git(&["commit", "-qam", "change pinned citations"]);
        let moved = repository_ref_sha(root.to_str().unwrap(), "HEAD").unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let nested = root.join("src");
        // The counter keys are literal: ref verification and diff use Git's root spelling.
        let git_root =
            prefrontal_base::worktree::repository_root(nested.to_str().unwrap()).unwrap();
        let git_children = || {
            git_command_count_for_test(&git_root, "rev-parse")
                + git_command_count_for_test(nested.to_str().unwrap(), "rev-parse")
                + git_command_count_for_test(&git_root, "diff")
        };
        let mut legacy_counts = Vec::new();
        let mut counts = Vec::new();
        let missing_pin = "1111111111111111111111111111111111111111";
        for (case, pinned, refs) in [
            ("pinned", pin.as_str(), [(&pin, 0), (&pin, 0), (&pin, 0)]),
            (
                "ahead",
                pin.as_str(),
                [(&moved, 2), (&moved, 2), (&moved, 2)],
            ),
            (
                "moving",
                pin.as_str(),
                [(&pin, 0), (&moved, 2), (&moved, 2)],
            ),
            (
                "revisited",
                pin.as_str(),
                [(&renamed, 1), (&moved, 2), (&renamed, 1)],
            ),
            (
                "failed_diff",
                missing_pin,
                [(&moved, 0), (&moved, 0), (&moved, 0)],
            ),
        ] {
            let id = format!("ct_fanout_drift_{case}");
            seed_spec_seat_prompt_campaign(&rt, &id);
            let member = seat_prompt_member(None, None);
            seat_prompt_insert_unit(
                &rt,
                &id,
                1,
                &seat_prompt_signature_unit(1, "renamed", "fn renamed()", &[]),
            );
            seat_prompt_insert_unit(
                &rt,
                &id,
                2,
                &seat_prompt_signature_unit(2, "söz", "fn söz()", &[]),
            );
            seat_prompt_open_round(&rt, &id, 0, 2, &member);
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE consult SET evidence_head_sha=?2,evidence_ref='review',resolved_scope_json=?3 WHERE consult_id=?1",
                rusqlite::params![id, pinned, json!({"root":nested}).to_string()]).unwrap();
            conn.execute(
                "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1 AND round=0",
                rusqlite::params![
                    id,
                    serde_json::to_string(&vec![Some(member.clone()); 3]).unwrap()
                ],
            )
            .unwrap();
            let mut snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            snapshot.plan_view =
                prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
                    snapshot.consult.role,
                    None,
                    Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
                    false,
                )
                .unwrap();
            let evidence = rt
                .store
                .list_consult_evidence(&id, Some(2))
                .unwrap()
                .iter()
                .map(evidence_record_to_unit)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let before = git_children();
            for (head, _) in refs {
                git(&["update-ref", "refs/heads/review", head]);
                let _ = evidence_drift_context(&snapshot.consult, &evidence);
            }
            legacy_counts.push(git_children() - before);
            let before = git_children();
            let attempts = rt
                .campaign
                .prepare_member_attempts_in_visit_for_test(
                    rt.owned_campaign_ports(),
                    &snapshot,
                    &member,
                    3,
                    |slot| {
                        git(&["update-ref", "refs/heads/review", refs[slot].0]);
                    },
                )
                .await
                .unwrap();
            counts.push(git_children() - before);
            for (slot, attempt) in attempts.iter().enumerate() {
                let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
                let prompt = payload["prompt"].as_str().unwrap();
                let (head, changed) = refs[slot];
                if head.as_str() == pinned {
                    assert!(
                        !prompt.contains("EVIDENCE DRIFT"),
                        "{case} slot {slot}: {prompt}"
                    );
                } else {
                    let expected = format!("EVIDENCE DRIFT\nevidence pinned at {}; review now {}; {changed} of the files cited in evidence changed since", &pinned[..12], &head[..12]);
                    let instruction = format!("findings that cite evidence for CHANGED files must say \"as of {}\" rather than present tense.", &pinned[..12]);
                    assert!(prompt.contains(&expected), "{case} slot {slot}: {prompt}");
                    assert_eq!(
                        prompt.contains(&instruction),
                        changed > 0,
                        "{case} slot {slot}: {prompt}"
                    );
                }
            }
        }
        assert_eq!(legacy_counts, [6, 9, 8, 9, 9]);
        assert_eq!(
            counts,
            [3, 5, 5, 6, 7],
            "Git children for pinned, ahead, moving, revisited, and failed comparisons"
        );
    }

    #[tokio::test]
    async fn crash_between_send_and_harvest_recovers_round_one_answer_not_round_zero() {
        let rt = runtime();
        let id = "ct_seat_session_crash";
        create_test_campaign(&rt, id, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        assert_eq!(round1.session_id, round0.session_id);
        let now = now_ms();
        let sent = match rt
            .store
            .transition_llm_attempt(
                &round1.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("round 1 becomes sent"),
        };
        // What Broca holds after the crash: one session with both rounds' answers.
        let answer0 = seat_session_verdict("round zero answer");
        let answer1 = seat_session_verdict("round one answer");
        let root = rt.store.get_consult(id).unwrap().unwrap().caller_directory;
        let run0 = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(std::path::Path::new(&root)),
            &round0.session_id,
            &round0.send_id,
        );
        let run1 = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(std::path::Path::new(&root)),
            &sent.session_id,
            &sent.send_id,
        );
        assert_ne!(run0, run1);
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .extend([
                (
                    run0.clone(),
                    seat_session_run_result(
                        &run0,
                        LlmRunnerLineageRunState::Completed,
                        Some(&answer0),
                    ),
                ),
                (
                    run1.clone(),
                    seat_session_run_result(
                        &run1,
                        LlmRunnerLineageRunState::Completed,
                        Some(&answer1),
                    ),
                ),
            ]);
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Completed),
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: vec![
                    seat_session_assistant(&answer0),
                    seat_session_assistant(&answer1),
                ],
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some(run1.clone()),
                    state: Some(LlmRunnerLineageRunState::Completed),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;

        let harvested = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(harvested.state, LlmAttemptState::Replied, "{harvested:?}");
        let verdict: String = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT verdict_json FROM member_verdict WHERE attempt_id=?1",
                [&sent.attempt_id],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            verdict.contains("round one answer"),
            "round 1 harvested its own answer: {verdict}"
        );
        assert!(!verdict.contains("round zero answer"), "{verdict}");
    }

    /// Round 1's run ended without an answer while round 0's answer is still the
    /// session's last assistant message: the harvest records no reply for round 1
    /// rather than taking round 0's.
    #[tokio::test]
    async fn continued_round_without_its_own_answer_never_takes_the_previous_round_answer() {
        let rt = runtime();
        let id = "ct_seat_session_no_answer";
        create_test_campaign(&rt, id, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        let now = now_ms();
        let sent = match rt
            .store
            .transition_llm_attempt(
                &round1.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("round 1 becomes sent"),
        };
        let answer0 = seat_session_verdict("round zero answer");
        let root = rt.store.get_consult(id).unwrap().unwrap().caller_directory;
        let run1 = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(std::path::Path::new(&root)),
            &sent.session_id,
            &sent.send_id,
        );
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run1.clone(),
                seat_session_run_result(&run1, LlmRunnerLineageRunState::Interrupted, None),
            );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Interrupted),
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: vec![seat_session_assistant(&answer0)],
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some(run1.clone()),
                    state: Some(LlmRunnerLineageRunState::Interrupted),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;

        let probed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_ne!(probed.state, LlmAttemptState::Replied, "{probed:?}");
        let verdicts: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM member_verdict WHERE attempt_id=?1",
                [&sent.attempt_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            verdicts, 0,
            "round 0's answer was not harvested as round 1's"
        );
    }

    /// A verdict seat's round 0, sent, with its run scripted to end with `final_text`
    /// as its final message and `report` as the run's structured-output report.
    fn seat_contract_fixture(
        rt: &ManagerRuntime,
        id: &str,
        final_text: Option<&str>,
        report: Option<crate::structured_output::RunReport>,
    ) -> (LlmAttemptRecord, String) {
        create_test_campaign(rt, id, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(rt, id, 0, 1, &member);
        let prepared = seat_session_prepare_with_submit_tool(rt, id, &member, report.is_some());
        let sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap()
        {
            // The transition returns a lean record; the fixture also checks the frozen wire body.
            FenceOutcome::Applied(attempt) => rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap(),
            FenceOutcome::Lost => panic!("round 0 becomes sent"),
        };
        let root = rt.store.get_consult(id).unwrap().unwrap().caller_directory;
        let run = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(std::path::Path::new(&root)),
            &sent.session_id,
            &sent.send_id,
        );
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Completed, final_text),
            );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.clone()),
                state: Some(LlmRunnerLineageRunState::Completed),
                final_step_finish_reason: Some("stop".into()),
                structured_output: report,
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: final_text.map(seat_session_assistant).into_iter().collect(),
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some(run.clone()),
                    state: Some(LlmRunnerLineageRunState::Completed),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });
        (sent, run)
    }

    fn seat_contract_repair_run(rt: &ManagerRuntime, text: &str) -> String {
        let run = "run-seat-repair".to_string();
        let mut probe = rt.campaign.consult_probe_script.lock().unwrap();
        let script = probe.as_mut().unwrap();
        script.status.run_id = Some(run.clone());
        script.read.lineage_state.last_run_id = Some(run.clone());
        script.read.messages = vec![seat_session_assistant(text)];
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Completed, Some(text)),
            );
        run
    }

    fn seat_contract_verdict_json(rt: &ManagerRuntime, attempt_id: &str) -> Option<String> {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT verdict_json FROM member_verdict WHERE attempt_id=?1",
                [attempt_id],
                |row| row.get(0),
            )
            .ok()
    }

    #[test]
    fn panel_member_persona_and_first_send_render_only_the_negotiated_path() {
        for submit_tool in [false, true] {
            let rt = runtime();
            let id = format!("ct_panel_member_path_{submit_tool}");
            create_test_campaign(&rt, &id, now_ms());
            let member = seat_prompt_member(None, None);
            seat_prompt_insert_unit(
                &rt,
                &id,
                1,
                &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
            );
            seat_prompt_open_round(&rt, &id, 0, 1, &member);
            let prepared = seat_session_prepare_with_submit_tool(&rt, &id, &member, submit_tool);
            let payload = seat_session_payload(&prepared);
            let system = payload["system"].as_str().expect("fixed role material");
            assert_eq!(
                system.contains("You have one tool, `submit_result`"),
                submit_tool,
                "{system}"
            );
            assert_eq!(
                system.contains("Finish with exactly one submit_result call"),
                submit_tool,
                "{system}"
            );
            assert_eq!(
                system.contains("Reply with exactly this JSON object and no other text"),
                !submit_tool,
                "{system}"
            );
            assert_eq!(
                system.contains("You have no tools."),
                !submit_tool,
                "{system}"
            );
            assert_eq!(system.contains("submit_result"), submit_tool, "{system}");
            assert!(!system.contains("{%"));
            assert_eq!(
                payload.get(crate::structured_output::SEND_FIELD).is_some(),
                submit_tool
            );
            let expected_tools: &[&str] = if submit_tool { &["record_claim"] } else { &[] };
            assert_eq!(seat_tool_names(&payload), expected_tools);
        }
    }

    fn seat_contract_observation(rt: &ManagerRuntime, run: &str) -> Value {
        let row = rt
            .store
            .list_observe_runs(None, 50, Some("oneshot"))
            .unwrap()
            .into_iter()
            .find(|row| row.run_key == run)
            .expect("the contract run is recorded on observe_runs");
        serde_json::from_str::<Value>(&row.detail_json).unwrap()["structuredOutput"].clone()
    }

    /// A panel member's seat runs a tool loop, so its send carries the verdict schema in
    /// submit_tool mode and the attempt row records the schema's digest. The run ends at
    /// its submit_result call with no final text; the verdict is the value Broca
    /// validated, read from the run's structured output, and the run is accounted with
    /// the calls Broca skipped beside the submission.
    #[tokio::test]
    async fn panel_member_run_ending_in_submit_result_is_harvested_from_the_structured_value() {
        let rt = runtime();
        let contract = crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT;
        let submitted: Value =
            serde_json::from_str(&seat_session_verdict("submitted through submit_result")).unwrap();
        let report = crate::structured_output::RunReport {
            enforcement: "enforced".into(),
            validation: "passed".into(),
            mode: Some("submit_tool".into()),
            value: Some(submitted),
            skipped_siblings: Some(vec![crate::structured_output::SkippedSibling {
                tool_call_id: "call-2".into(),
                tool: "read".into(),
            }]),
            ..Default::default()
        };
        let (sent, run) = seat_contract_fixture(&rt, "ct_seat_submit_result", None, Some(report));
        let payload = seat_session_payload(&sent);
        assert_eq!(
            payload[crate::structured_output::SEND_FIELD],
            contract.send_member()
        );
        assert_eq!(
            payload[crate::structured_output::SEND_FIELD]["mode"],
            "submit_tool"
        );
        assert_eq!(
            payload[crate::structured_output::FROZEN_CONTRACT_KEY],
            contract.frozen_record()
        );

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now_ms())
            .await;

        let harvested = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(harvested.state, LlmAttemptState::Replied, "{harvested:?}");
        let verdict =
            seat_contract_verdict_json(&rt, &sent.attempt_id).expect("a recorded verdict");
        assert!(
            verdict.contains("submitted through submit_result"),
            "{verdict}"
        );
        assert_eq!(
            seat_contract_observation(&rt, &run),
            json!({"contract": "athena.panel_member", "enforcement": "enforced", "validation": "passed",
                    "skippedSiblings": [{"toolCallId": "call-2", "tool": "read"}],
                    "replyParses": true, "harvestedFrom": "structured_output", "declarationSource": "submit_tool"})
        );
    }

    #[tokio::test]
    async fn panel_member_submit_result_survives_a_provider_failure() {
        let rt = runtime();
        let submitted = serde_json::from_str(&seat_session_verdict(
            "submitted before the provider failed",
        ))
        .unwrap();
        let report = crate::structured_output::RunReport {
            enforcement: "enforced".into(),
            validation: "passed".into(),
            mode: Some("submit_tool".into()),
            value: Some(submitted),
            ..Default::default()
        };
        let (sent, run) =
            seat_contract_fixture(&rt, "ct_seat_submit_provider_failure", None, Some(report));
        {
            let mut probe = rt.campaign.consult_probe_script.lock().unwrap();
            let script = probe.as_mut().unwrap();
            script.status.state = Some(LlmRunnerLineageRunState::Error);
            script.status.error =
                Some(json!({"code":"provider_error","message":"closing step failed"}));
            script.read.lineage_state.state = Some(LlmRunnerLineageRunState::Error);
        }
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Error, None),
            );

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now_ms())
            .await;

        let verdict = seat_contract_verdict_json(&rt, &sent.attempt_id)
            .expect("the submitted verdict is recorded");
        assert!(
            verdict.contains("submitted before the provider failed"),
            "{verdict}"
        );
    }

    /// A seat run Broca reported no structured output for (an older Broca, or a model
    /// that answered in text) is harvested from its final text by the same decoder.
    #[tokio::test]
    async fn panel_member_run_without_structured_output_falls_back_to_its_text() {
        let rt = runtime();
        let answer = seat_session_verdict("answered in text");
        let (sent, run) = seat_contract_fixture(&rt, "ct_seat_text_fallback", Some(&answer), None);
        let payload = seat_session_payload(&sent);
        assert!(payload.get(crate::structured_output::SEND_FIELD).is_none());
        assert!(!payload["system"]
            .as_str()
            .unwrap()
            .contains("submit_result"));

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now_ms())
            .await;

        let harvested = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(harvested.state, LlmAttemptState::Replied, "{harvested:?}");
        let verdict =
            seat_contract_verdict_json(&rt, &sent.attempt_id).expect("a recorded verdict");
        assert!(verdict.contains("answered in text"), "{verdict}");
        assert_eq!(
            seat_contract_observation(&rt, &run),
            json!({"contract": "athena.panel_member", "enforcement": "none",
                    "replyParses": true, "harvestedFrom": "final_text", "declarationSource": "text"})
        );
    }

    #[tokio::test]
    async fn panel_member_malformed_tool_input_uses_the_text_refusal_ladder() {
        let valid_text =
            seat_session_verdict("a valid text answer cannot replace a refused submission");
        let mut malformed: Value = serde_json::from_str(&valid_text).unwrap();
        malformed["verdict_status"] = json!("not-a-verdict-status");
        for (source, validation) in [("text", "absent"), ("tool", "passed"), ("tool", "failed")] {
            let rt = runtime();
            let id = format!("ct_seat_malformed_{source}_{validation}");
            let report = (source == "tool").then(|| crate::structured_output::RunReport {
                mode: Some("submit_tool".into()),
                enforcement: "enforced".into(),
                validation: validation.into(),
                // A failed report deliberately carries decodable input: the schema refusal
                // must win even when the phase's lenient decoder would accept the value.
                value: Some(if validation == "failed" {
                    serde_json::from_str(&valid_text).unwrap()
                } else {
                    malformed.clone()
                }),
                errors: Some(vec!["#/verdict_status: invalid status".into()]),
                ..Default::default()
            });
            let final_text = if source == "text" {
                malformed.to_string()
            } else {
                valid_text.clone()
            };
            let (sent, run) = seat_contract_fixture(&rt, &id, Some(&final_text), report);

            rt.campaign
                .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now_ms())
                .await;

            let waiting = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            assert_eq!(
                waiting.state,
                LlmAttemptState::Sent,
                "one repair turn before refusal"
            );
            let marker = attempt_reply_repair_marker(&waiting).expect("one same-session repair");
            assert!(seat_contract_verdict_json(&rt, &sent.attempt_id).is_none());
            let repair_run = seat_contract_repair_run(&rt, &final_text);
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &waiting,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms(),
                )
                .await;

            let refused = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            assert_eq!(
                refused.state,
                LlmAttemptState::Failed,
                "{source}/{validation}: {refused:?}"
            );
            let final_marker = attempt_reply_repair_marker(&refused).unwrap();
            assert_eq!(final_marker["sendId"], marker["sendId"]);
            assert!(
                final_marker.get("secondRefusal").is_some(),
                "{final_marker}"
            );
            assert!(seat_contract_verdict_json(&rt, &sent.attempt_id).is_none());
            let error: Value =
                serde_json::from_str(refused.error_json.as_deref().unwrap()).unwrap();
            assert_eq!(error["code"], "member_verdict_invalid_shape", "{error}");
            assert_eq!(
                seat_contract_observation(&rt, &run)["declarationSource"],
                if source == "tool" {
                    "submit_tool"
                } else {
                    "text"
                }
            );
            assert_eq!(
                seat_contract_observation(&rt, &repair_run)["declarationSource"],
                if source == "tool" {
                    "submit_tool"
                } else {
                    "text"
                }
            );
            if validation == "failed" {
                assert_eq!(error["structured_output"]["validation"], "failed");
                assert!(error["detail"]
                    .as_str()
                    .unwrap()
                    .contains("#/verdict_status"));
            }
        }
    }

    /// An absent submission gets one repair turn. If the second turn also omits
    /// submit_result, its valid answer text still reaches the original fallback.
    #[tokio::test]
    async fn panel_member_run_with_absent_validation_falls_back_to_its_text() {
        let rt = runtime();
        let answer = seat_session_verdict("text after an absent submission");
        let report = crate::structured_output::RunReport {
            enforcement: "best_effort".into(),
            reason: Some("catalog_unknown".into()),
            validation: "absent".into(),
            mode: Some("submit_tool".into()),
            skipped_siblings: Some(Vec::new()),
            ..Default::default()
        };
        let (sent, run) =
            seat_contract_fixture(&rt, "ct_seat_absent_fallback", Some(&answer), Some(report));

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now_ms())
            .await;

        let waiting = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(waiting.state, LlmAttemptState::Sent);
        let marker =
            attempt_reply_repair_marker(&waiting).expect("an absent submission gets one repair");
        assert_eq!(marker["firstRefusal"]["code"], "submit_tool_absent");
        assert!(seat_contract_verdict_json(&rt, &sent.attempt_id).is_none());
        assert_eq!(
            seat_contract_observation(&rt, &run)["harvestedFrom"],
            "submission_absent"
        );
        let repair_run = seat_contract_repair_run(&rt, &answer);
        rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                &waiting,
                &rt.core_ctx.project_root,
                None,
                now_ms(),
            )
            .await;

        let verdict =
            seat_contract_verdict_json(&rt, &sent.attempt_id).expect("a recorded verdict");
        assert!(
            verdict.contains("text after an absent submission"),
            "{verdict}"
        );
        assert_eq!(
            seat_contract_observation(&rt, &repair_run)["harvestedFrom"],
            "final_text"
        );
        let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(replied.state, LlmAttemptState::Replied);
        let final_marker = attempt_reply_repair_marker(&replied).unwrap();
        assert_eq!(final_marker["sendId"], marker["sendId"]);
        assert_eq!(final_marker["secondRefusal"]["code"], "submit_tool_absent");
    }

    /// Every leg of a seat's session sends the same schema bytes: round 1, sent as the
    /// next turn of round 0's session, carries round 0's member byte for byte. A round
    /// whose stored session was opened under another schema starts a fresh session.
    #[test]
    fn seat_rounds_keep_one_reply_schema_across_continuation_legs() {
        let rt = runtime();
        let id = "ct_seat_schema_legs";
        create_test_campaign(&rt, id, now_ms());
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        assert_eq!(
            round1.session_id, round0.session_id,
            "round 1 continues round 0's session"
        );
        let member_bytes = |attempt: &LlmAttemptRecord| {
            serde_json::to_string(
                &seat_session_payload(attempt)[crate::structured_output::SEND_FIELD],
            )
            .unwrap()
        };
        assert_eq!(
            member_bytes(&round0),
            serde_json::to_string(
                &crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT.send_member()
            )
            .unwrap()
        );
        assert_eq!(member_bytes(&round1), member_bytes(&round0));
        assert_eq!(
            seat_session_payload(&round1)[crate::structured_output::FROZEN_CONTRACT_KEY],
            seat_session_payload(&round0)[crate::structured_output::FROZEN_CONTRACT_KEY]
        );

        // The same seat in another consult whose round 0 went out under an earlier schema.
        let id = "ct_seat_schema_changed";
        create_test_campaign(&rt, id, now_ms());
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let round0 = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &round0.attempt_id);
        let mut stored = seat_session_payload(&round0);
        stored[crate::structured_output::SEND_FIELD]["schema"]["title"] =
            json!("an earlier revision");
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
                rusqlite::params![round0.attempt_id, stored.to_string()],
            )
            .unwrap();
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let round1 = seat_session_prepare(&rt, id, &member);
        assert_ne!(round1.session_id, round0.session_id);
        assert_eq!(
            seat_session_layout(&round1),
            json!({ "mode": "fresh", "rule": "structured_output_changed" })
        );
    }

    fn exhaustion_fixture(
        rt: &ManagerRuntime,
        id: &str,
        variant: &str,
    ) -> (LlmAttemptRecord, String, PathBuf) {
        create_test_campaign(rt, id, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let mut member = seat_prompt_member(None, None);
        member.route_key = "anthropic/claude-opus-5-5".into();
        member.prompt_params = json!({"variant": variant});
        seat_prompt_insert_unit(
            rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(rt, id, 0, 1, &member);
        let prepared = seat_session_prepare(rt, id, &member);
        rt.store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let sent = rt
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        let root = PathBuf::from(rt.store.get_consult(id).unwrap().unwrap().caller_directory);
        let run = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(&root),
            &sent.session_id,
            &sent.send_id,
        );
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Completed, Some("")),
            );
        let read = LlmRunnerReadSnapshot {
            messages: vec![CanonicalMessage {
                notice: false,
                message_id: None,
                parts: vec![CanonicalPart::Reasoning {
                    text: "thinking, not a verdict".into(),
                }],
                ..seat_session_assistant("")
            }],
            lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                last_run_id: Some(run.clone()),
                state: Some(LlmRunnerLineageRunState::Completed),
                reason: None,
                pause_reason: None,
                error: None,
                usage: None,
            },
        };
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.clone()),
                state: Some(LlmRunnerLineageRunState::Completed),
                final_step_finish_reason: Some("length".into()),
                usage: Some(
                    json!({"input_tokens": 100, "output_tokens": 64000, "reasoning_tokens": 64000, "cached_input_tokens": 0, "cache_write_tokens": 0}),
                ),
                ..Default::default()
            },
            read,
        });
        (sent, run, root)
    }

    #[tokio::test]
    async fn completed_opus_length_without_answer_fails_immediately_with_own_run_diagnostics() {
        let rt = runtime();
        let (sent, run, _) = exhaustion_fixture(&rt, "ct_opus_exhausted", "xhigh");
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, sent.created_at + 1)
            .await;
        let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(failed.attempt_id, sent.attempt_id);
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.cancel_grace_at, None);
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["code"], "output_exhausted_without_answer");
        assert_eq!(error["attempt_id"], sent.attempt_id);
        assert_eq!(error["run_id"], run);
        assert_eq!(error["final_step_finish_reason"], "length");
        assert_eq!(error["output_tokens"], 64000);
        assert_eq!(error["reasoning_tokens"], 64000);
        assert_eq!(error["reasoning_only"], true);
        assert_eq!(error["answer_missing"], true);
        assert!(failed.rejected_text.is_none());
    }

    #[tokio::test]
    async fn completed_length_with_cut_off_answer_is_output_exhaustion_not_unparseable() {
        // A length finish that leaves a partial JSON answer is the same budget miss as
        // an empty one. Recording it as unparseable retries the same ceiling and never
        // steps the effort down or re-seats the slot.
        let rt = runtime();
        let (sent, run, _) = exhaustion_fixture(&rt, "ct_length_cut_off_answer", "xhigh");
        let cut_off = "```json\n{\"verdict_status\":\"final\",\"narrative\":\"scale ";
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Completed, Some(cut_off)),
            );
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, sent.created_at + 1)
            .await;
        let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["code"], "output_exhausted_without_answer");
        assert_ne!(error["code"], "member_reply_unparseable");
        assert_eq!(error["run_id"], run);
        assert_eq!(error["final_step_finish_reason"], "length");
        assert_eq!(error["answer_missing"], false);
        assert_eq!(error["reply_cut_off"], true);
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.cancel_grace_at, None);
        assert_eq!(failed.rejected_text.as_deref(), Some(cut_off));
    }

    #[tokio::test]
    async fn completed_length_no_answer_supersedes_provisional_probe_error() {
        let rt = runtime();
        let (sent, run, root) = exhaustion_fixture(&rt, "ct_length_after_probe_error", "high");
        let provisional = json!({"code":"transport","message":"a previous status read failed"});
        rt.store
            .record_attempt_error(&sent.attempt_id, &provisional.to_string(), sent.created_at)
            .unwrap();
        let sent = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &root,
                    None,
                    sent.created_at + 1
                )
                .await
        );
        let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["attempt_id"], sent.attempt_id);
        assert_eq!(error["run_id"], run);
        assert_eq!(error["code"], "output_exhausted_without_answer");
        assert_eq!(error["prior_error"], provisional);
    }

    #[tokio::test]
    async fn completed_without_length_is_not_misclassified_as_output_exhaustion() {
        let rt = runtime();
        let (sent, run, _) = exhaustion_fixture(&rt, "ct_completed_without_length", "xhigh");
        rt.campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .status
            .final_step_finish_reason = Some("stop".into());
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, sent.created_at + 1)
            .await;
        let attempt = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(attempt.attempt_id, sent.attempt_id);
        assert_eq!(attempt.state, LlmAttemptState::Canceling);
        assert_eq!(attempt.error_json, None);
        assert_eq!(
            *rt.campaign.consult_run_status_probes.lock().unwrap(),
            vec![Some(run)]
        );
    }

    #[tokio::test]
    async fn continued_cancelled_round_grace_uses_own_run_never_prior_answer() {
        let rt = runtime();
        let id = "ct_cancelled_continued_round";
        create_test_campaign(&rt, id, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let member = seat_prompt_member(None, None);
        seat_prompt_insert_unit(
            &rt,
            id,
            1,
            &seat_prompt_signature_unit(1, "load", "fn load() -> Config", &[]),
        );
        seat_prompt_open_round(&rt, id, 0, 1, &member);
        let prior = seat_session_prepare(&rt, id, &member);
        seat_session_mark_replied(&rt, &prior.attempt_id);
        seat_prompt_open_round(&rt, id, 1, 1, &member);
        let current = seat_session_prepare(&rt, id, &member);
        assert_eq!(prior.session_id, current.session_id);
        let now = now_ms();
        // An ordered send may join an existing run; use its send.status response
        // to identify this round's run. Leave the prior answer in the session so
        // cancel grace cannot mistake it for a result from the cancelled round.
        let (run0, run1) = ("prior-round-run", "cancelled-round-run");
        let answer = seat_session_verdict("previous valid answer");
        let status_probes = Arc::new(Mutex::new(Vec::new()));
        let result_probes = Arc::new(Mutex::new(Vec::new()));
        let send_probes = Arc::new(Mutex::new(Vec::new()));
        let session_sends = Arc::new(Mutex::new(Vec::new()));
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new({
                    let status_probes = status_probes.clone();
                    let result_probes = result_probes.clone();
                    let send_probes = send_probes.clone();
                    let session_sends = session_sends.clone();
                    move |_, request| {
                        let answer = answer.clone();
                        let status_probes = status_probes.clone();
                        let result_probes = result_probes.clone();
                        let send_probes = send_probes.clone();
                        let session_sends = session_sends.clone();
                        Box::pin(async move {
                            Ok(match request["method"].as_str().unwrap() {
                                "session.send" => {
                                    session_sends
                                        .lock()
                                        .unwrap()
                                        .push(request["params"]["send_id"].clone());
                                    json!({"state":"pending", "submission_id":"cancelled-round-submission"})
                                }
                                "session.baseline" => {
                                    json!({"state":"ready", "baseline":{"items":[], "tool_names":[]}})
                                }
                                "session.send_status" => {
                                    send_probes
                                        .lock()
                                        .unwrap()
                                        .push(request["params"]["send_id"].clone());
                                    json!({"state":"finished", "run_id":run1, "reason":"cancelled",
                                "delivered":{"as":"turn", "ref":run1}})
                                }
                                "run.status" => {
                                    status_probes
                                        .lock()
                                        .unwrap()
                                        .push(request["params"]["run_id"].clone());
                                    if request["params"]["run_id"] == run1 {
                                        json!({"state":"cancelled", "run_id":run1})
                                    } else {
                                        json!({"state":"completed", "run_id":run0})
                                    }
                                }
                                "run.result" => {
                                    result_probes
                                        .lock()
                                        .unwrap()
                                        .push(request["params"]["run_id"].clone());
                                    if request["params"]["run_id"] == run1 {
                                        json!({"state":"cancelled", "run_id":run1})
                                    } else {
                                        json!({"state":"completed", "run_id":run0,
                                    "final_message":{"ordinal":3, "mid":"m3", "text":answer}})
                                    }
                                }
                                "session.read" => {
                                    json!({"history_version":1,"incarnation":"cancel-grace-record","messages":[{"ordinal":3,"mid":"m3",
                            "message":{"role":"assistant", "content":[{"type":"text", "text":answer}]}}],
                            "lineage_state":{"state":"completed", "last_run_id":run0}})
                                }
                                other => panic!("unexpected cancel-grace call {other}"),
                            })
                        })
                    }
                }),
            );
        *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}],
            "capabilities":["delivery_order", "send_status"]});
        let consumer = broca.consumer();
        rt.work.set_llm_runner_consumer_for_test(consumer.clone());
        assert!(consumer
            .send_frozen(
                &rt.core_ctx.project_root,
                &current.session_id,
                &current.send_payload_json
            )
            .await
            .unwrap()
            .queued());
        rt.store
            .transition_llm_attempt(
                &current.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        rt.store
            .begin_canceling(
                &rt.store
                    .get_llm_attempt(&current.attempt_id)
                    .unwrap()
                    .unwrap(),
                now,
            )
            .unwrap();
        rt.store
            .mark_cancel_attempted(&current.attempt_id, now, now, now)
            .unwrap();
        let current = rt
            .store
            .get_llm_attempt(&current.attempt_id)
            .unwrap()
            .unwrap();
        assert!(
            rt.campaign
                .consult_runtime_drive_canceling_consult_attempt(
                    rt.owned_campaign_ports(),
                    &current,
                    now + 1
                )
                .await
        );
        let settled = rt
            .store
            .get_llm_attempt(&current.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(settled.attempt_id, current.attempt_id);
        assert_eq!(settled.state, LlmAttemptState::Failed);
        let error: Value = serde_json::from_str(settled.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            error["code"],
            "cancel_grace_terminal_without_result_superseded"
        );
        assert_eq!(error["attempt_id"], current.attempt_id);
        assert_eq!(error["run_id"], run1);
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &settled, now + 2)
            .await;
        assert_eq!(*session_sends.lock().unwrap(), vec![json!(current.send_id)]);
        assert_eq!(*send_probes.lock().unwrap(), vec![json!(current.send_id)]);
        assert_eq!(*status_probes.lock().unwrap(), vec![json!(run1)]);
        assert_eq!(*result_probes.lock().unwrap(), vec![json!(run1)]);
        assert!(rt
            .store
            .get_consult_snapshot(id)
            .unwrap()
            .unwrap()
            .member_verdicts
            .is_empty());
    }

    #[tokio::test]
    async fn completed_valid_answer_is_harvested_before_cancel() {
        let rt = runtime();
        let (sent, run, _) = exhaustion_fixture(&rt, "ct_answer_at_deadline", "high");
        let answer = seat_session_verdict("valid at deadline");
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                seat_session_run_result(&run, LlmRunnerLineageRunState::Completed, Some(&answer)),
            );
        let now = now_ms();
        rt.store
            .begin_canceling(
                &rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap(),
                now,
            )
            .unwrap();
        let canceling = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert!(
            rt.campaign
                .consult_runtime_drive_canceling_consult_attempt(
                    rt.owned_campaign_ports(),
                    &canceling,
                    now
                )
                .await
        );
        let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(replied.attempt_id, sent.attempt_id);
        assert_eq!(replied.state, LlmAttemptState::Replied);
        assert_eq!(replied.error_json, None);
        assert_eq!(replied.cancel_grace_at, None);
        assert_eq!(
            *rt.campaign.consult_run_status_probes.lock().unwrap(),
            vec![Some(run)]
        );
        let verdicts = rt
            .store
            .get_consult_snapshot(&sent.consult_id)
            .unwrap()
            .unwrap()
            .member_verdicts;
        assert_eq!(verdicts.len(), 1);
        assert_eq!(verdicts[0].attempt_id, sent.attempt_id);
    }

    #[tokio::test]
    async fn consult_harvest_reuses_only_same_run_terminal_status() {
        for scenario in ["terminal", "other_run", "active"] {
            let rt = runtime();
            let (sent, run, root) =
                exhaustion_fixture(&rt, &format!("ct_reuse_{scenario}"), "high");
            let mut observed = rt
                .campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .status
                .clone();
            match scenario {
                "other_run" => observed.run_id = Some("another-run".into()),
                "active" => observed.state = Some(LlmRunnerLineageRunState::Active),
                _ => {}
            }
            assert!(
                rt.campaign
                    .harvest_terminal_consult_attempt_with_status(
                        rt.owned_campaign_ports(),
                        &sent,
                        &root,
                        None,
                        Some(observed),
                        sent.created_at + 1
                    )
                    .await
            );
            let probes = rt.campaign.consult_run_status_probes.lock().unwrap();
            assert_eq!(
                *probes,
                if scenario == "terminal" {
                    vec![]
                } else {
                    vec![Some(run)]
                },
                "{scenario}"
            );
            let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
            assert_eq!(error["code"], "output_exhausted_without_answer");
            assert_eq!(error["final_step_finish_reason"], "length");
        }
    }

    #[tokio::test]
    async fn output_exhaustion_steps_down_once_only_to_a_catalog_variant_without_capping_output() {
        for (from, offered, expected) in [
            ("xhigh", vec!["medium", "high"], Some("high")),
            ("high", vec!["medium"], Some("medium")),
            ("medium", vec!["high"], None),
        ] {
            let recorder = Arc::new(
                crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder::default(
                ),
            );
            let mut facts = Vec::new();
            for variant in offered {
                let mut fact = crate::runtime_tests::consult_worktree::consult::panel_test_fact();
                fact.provider_id = "anthropic".into();
                fact.model_id = "claude-opus-5-5".into();
                fact.variant = Some(variant.into());
                facts.push(fact);
            }
            *recorder.live_panel_facts.lock().unwrap() = Some(facts);
            let rt = crate::manager_runtime::tests::runtime_with_cooldown_recorder(recorder);
            rt.campaign.consult.use_manual_drives_for_test();
            let (sent, _, root) = exhaustion_fixture(&rt, "ct_variant_step_down", from);
            assert!(
                rt.campaign
                    .harvest_terminal_consult_attempt(
                        rt.owned_campaign_ports(),
                        &sent,
                        &root,
                        None,
                        sent.created_at + 1
                    )
                    .await
            );
            let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            let consult = rt.store.get_consult(&sent.consult_id).unwrap().unwrap();
            let retry = rt
                .campaign
                .create_consult_successor(rt.campaign_ports(), &consult, &failed)
                .unwrap();
            let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
            match expected {
                Some(expected) => {
                    let retry = retry.expect("catalog step-down");
                    let old: Value = serde_json::from_str(&sent.send_payload_json).unwrap();
                    let new: Value = serde_json::from_str(&retry.send_payload_json).unwrap();
                    assert_eq!(new["model"]["variant"], expected);
                    assert_eq!(
                        new["generation"], old["generation"],
                        "no output cap added or changed"
                    );
                    assert_eq!(error["recovery"]["action"], "reasoning_step_down");
                    assert_eq!(
                        rt.campaign
                            .output_exhaustion_recovery(rt.campaign_ports(), &retry)
                            .await["action"],
                        "reseat",
                        "no second step-down on the same seat/model"
                    );
                }
                None => {
                    assert!(retry.is_none(), "no identical frozen retry");
                    assert_eq!(error["recovery"]["action"], "reseat");
                }
            }
        }
    }

    pub(crate) fn owner_answer_decision(seq: i64, answer: &str) -> SpecDecisionRecord {
        SpecDecisionRecord {
            campaign_id: "ct_refire_fold".to_string(),
            round_index: 2,
            seq,
            kind: SpecDecisionKind::OwnerAnswer,
            verdict: Some(SpecDecisionVerdict::Escalate),
            trigger: Some("owner_answer".to_string()),
            trajectory_json: "[1]".to_string(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".to_string(),
            section_citations_json: "[]".to_string(),
            payload_text: json!({"decision": "park", "answer": answer}).to_string(),
            actor: "owner".to_string(),
            created_at_ms: 1_000 + seq,
            edition: format!("edition-{seq}"),
        }
    }

    fn supplied_ruling_decision(seq: i64, text: &str) -> SpecDecisionRecord {
        SpecDecisionRecord {
            kind: SpecDecisionKind::SuppliedRuling,
            payload_text: text.into(),
            trigger: Some(json!({"provenance": "supplied_file"}).to_string()),
            ..owner_answer_decision(seq, text)
        }
    }

    // Restated ids and duplicate answers share one durable ruling body: the
    // verbatim duplicate answer is not embedded a second time.
    #[test]
    fn refire_rulings_fold_restated_ids_and_duplicate_answers() {
        let first = "Option 3.\n\nR20 SERVE-ONCE: old wording.\n\nR21 OVEN PLACEMENT: old wording that a later answer supersedes.";
        let restated = "Option 3, then I refire.\n\nR21 OVEN PLACEMENT: the one-oven rule covers both kitchens (supersedes R21).\n\nR22 CLEANING: a spill stops the timer.";
        let answers = vec![
            owner_answer_decision(0, first),
            owner_answer_decision(1, restated),
            owner_answer_decision(2, restated),
        ];
        let body = spec_refire_rulings(None, &answers).unwrap().body.unwrap();
        assert_eq!(
            body.matches("R21 OVEN PLACEMENT").count(),
            1,
            "one R21 statement: {body}"
        );
        assert!(body.contains("the one-oven rule covers both kitchens"));
        assert!(!body.contains("old wording that a later answer supersedes"));
        assert_eq!(
            body.matches("R20 SERVE-ONCE").count(),
            1,
            "unrestated rulings stay"
        );
        assert_eq!(
            body.matches("R22 CLEANING").count(),
            1,
            "duplicate answer folded: {body}"
        );
        assert_eq!(body.matches("### recorded owner answer").count(), 2);
        assert!(
            body.contains("Option 3.\n"),
            "non-ruling preamble of a kept answer stays"
        );
    }

    #[test]
    fn refire_ruling_paragraph_ids_are_recognized_narrowly() {
        assert_eq!(ruling_paragraph_id("R7 SOUPS: text").as_deref(), Some("R7"));
        assert_eq!(
            ruling_paragraph_id("#### R14. Replacement.").as_deref(),
            Some("R14")
        );
        assert_eq!(
            ruling_paragraph_id("R14. Replacement.").as_deref(),
            Some("R14")
        );
        assert_eq!(
            ruling_paragraph_id("R14: Replacement.").as_deref(),
            Some("R14")
        );
        assert_eq!(ruling_paragraph_id("R-C. Any test").as_deref(), Some("R-C"));
        assert_eq!(
            ruling_paragraph_id("CR-12 PUBLIC MENU").as_deref(),
            Some("CR-12")
        );
        assert_eq!(ruling_paragraph_id(UNNUMBERED_REFIRE_PROMPT), None);
        assert_eq!(ruling_paragraph_id("R14 settles the finding."), None);
        assert_eq!(ruling_paragraph_id("R14 Changed: keep the section."), None);
        assert_eq!(ruling_paragraph_id("Rulings R1-R18 stand"), None);
        assert_eq!(ruling_paragraph_id("Reason: the file"), None);
        assert_eq!(ruling_paragraph_id("R12345 too long"), None);
    }

    #[test]
    fn refire_ruling_application_specimens_list_every_required_id() {
        // The prompt must list every key the application reply has to carry.
        // R1 labels the citation ruling; the unlabelled guidance gets the
        // synthetic key `owner-guidance`.
        let citation = r#"Citation ruling R1 (wording only, no design change). The two mentions of `cards/*.txt` aren't citations. They say where the recipe cards must NOT live. Rewrite both without a path pattern:
- acceptance_sketch item 2, first sentence: "Every recipe is a `Card` record compiled into the `garden-menu` page, not a separate text file, because the page has no import folder."
- constraints, Card location (F04), the bullet about where the photos live: "The photos of these recipes are `Card` records compiled into the `garden-menu` page. example-menu has no import folder (`crates/example-menu/Cargo.toml:3-5`), so a separate text file can't reach them."
Everything else in the fold stands as minted."#;
        let guidance = r#"Chair ruling on open question 1: (a). A second-step `new` result adds the recipe through the importer when `recipes.auto_add` is true, keeping the present behaviour; with `auto_add: false` it stays pending. Evidence: the sample imports sorted new recipes well (all 12 samples were right, none was added twice), and removing the photo block from step one made the ingredient lists longer. A `duplicate` result therefore adds the recipe with a plain link to N, and both stay visible and searchable.

Chair ruling on the merge bar: keep this round's rule. A merge that only drops a repeated ingredient stays pending this release.

Run one more review round to confirm the new import steps, the combined shopping list and the default values. Fix the findings in the text, add no new features beyond what's needed, then mint."#;
        for (body, expected_ids, expected_keys) in [
            (citation, vec!["R1"], "[\"R1\"]"),
            (guidance, vec!["owner-guidance"], "[\"owner-guidance\"]"),
        ] {
            let mut decision = owner_answer_decision(0, body);
            decision.kind = SpecDecisionKind::SuppliedRuling;
            decision.payload_text = body.to_string();
            let projection = spec_refire_rulings(None, &[decision])
                .unwrap()
                .body
                .unwrap();
            let mut document = SpecDocument::new();
            document.sections.insert(SPEC_REFIRE_RULINGS_SECTION.to_string(), format!(
                "The following chair rulings are normative and override conflicting earlier text.\n\n{projection}"
            ));
            let plan = spec_ruling_plan(&document).unwrap();
            assert_eq!(plan.ordinary_ids, expected_ids, "{body}");
            assert!(
                plan.ordinary.contains(body),
                "unlabelled guidance must not be lost"
            );
            let prompt = spec_ruling_application_prompt_for_plan(&document, &plan).unwrap();
            assert!(
                prompt.contains(&format!(
                    "Required ruling_dispositions keys (JSON array): {expected_keys}."
                )),
                "{prompt}"
            );
            if body == guidance {
                assert!(
                    prompt.contains("`owner-guidance` covers all unlabelled owner guidance below."),
                    "{prompt}"
                );
            }
            let reply: SpecAggregatorReply = serde_json::from_value(json!({
                "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
                "ruling_dispositions": if body == citation {
                    json!({"R1": "applied: citation wording corrected"})
                } else {
                    json!({"owner-guidance": "applied: recipe import guidance applied"})
                }
            }))
            .unwrap();
            reply
                .validate_ruling_dispositions(&plan.ordinary_ids)
                .unwrap();
            let missing: SpecAggregatorReply =
                serde_json::from_value(json!({"schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1})).unwrap();
            assert!(missing
                .validate_ruling_dispositions(&plan.ordinary_ids)
                .unwrap_err()
                .contains(expected_ids[0]));
        }
    }

    #[test]
    fn refire_ruling_application_keys_headings_and_prose_add_no_textual_ids() {
        // A rulings heading on its own only introduces a list: it is neither a
        // textual id nor owner guidance, so it yields no disposition key.
        for text in ["rulings:", "# Rulings", "## rulings:"] {
            assert_eq!(ruling_paragraph_id(text), None, "{text}");
            let mut document = SpecDocument::new();
            document
                .sections
                .insert(SPEC_REFIRE_RULINGS_SECTION.to_string(), text.to_string());
            let plan = spec_ruling_plan(&document).unwrap();
            assert!(
                plan.ordinary_ids.is_empty(),
                "{text}: {:?}",
                plan.ordinary_ids
            );
        }
        for text in [
            "Chair ruling on the merge bar: keep it.",
            "Ruling applies to the draft.",
            "READ this guidance.",
            "Ruling R1suffix is not an id.",
        ] {
            assert_eq!(ruling_paragraph_id(text), None, "{text}");
            let mut document = SpecDocument::new();
            document
                .sections
                .insert(SPEC_REFIRE_RULINGS_SECTION.to_string(), text.to_string());
            let plan = spec_ruling_plan(&document).unwrap();
            assert_eq!(plan.ordinary_ids, vec!["owner-guidance"], "{text}");
            assert!(plan.ordinary.contains(text));
        }
        let mut document = SpecDocument::new();
        document.sections.insert(
            SPEC_REFIRE_RULINGS_SECTION.to_string(),
            "rulings:\n\nR3. First.\n\n## Rulings\n\nR27: Second.".to_string(),
        );
        let plan = spec_ruling_plan(&document).unwrap();
        assert_eq!(plan.ordinary_ids, vec!["R3", "R27"]);
        let prompt = spec_ruling_application_prompt_for_plan(&document, &plan).unwrap();
        assert!(
            prompt.contains("Required ruling_dispositions keys (JSON array): [\"R3\",\"R27\"].")
        );
    }

    #[test]
    fn ruling_label_families_split_c13_r5_to_r12_and_keep_body_lists() {
        let c_answer = format!("park for chair rulings\n\nChair rulings (binding):\n{}", (1..=13).map(|n| format!("C{n}. Binding consumer rule {n}.\n1. A body step mentions C3. mid-sentence.\n2. Another body step.\n")).collect::<String>());
        let r_answer = format!(
            "park for chair rulings\n\n{}",
            (5..=12)
                .map(|n| format!("R{n}. Binding release rule {n}.\n"))
                .collect::<String>()
        );
        let options = owner_loop_ask_options(OwnerLoopAskKind::Convergence, "ct_label_families", 2);
        for (answer, count, first, last) in
            [(&c_answer, 13, "C1", "C13"), (&r_answer, 8, "R5", "R12")]
        {
            let guidance = owner_loop_answer_guidance(answer, &options).unwrap();
            assert!(
                !guidance.starts_with("park for chair rulings"),
                "{guidance}"
            );
            assert_eq!(recorded_chair_ruling_count(&guidance), count);
            assert_eq!(
                SpecChairRulingCounts::of_texts([guidance.clone()]).items,
                count
            );
            let items = spec_ruling_items(&guidance);
            assert_eq!(items.len(), count);
            assert_eq!(items.first().unwrap().id, first);
            assert_eq!(items.last().unwrap().id, last);
            assert_eq!(
                inline_rulings_from_answer_text(answer).as_deref(),
                Some(answer.trim())
            );
        }
        let mixed = "C1. First rule.\n1. Body list.\nText mentions D1. without creating authority.\nD1. Second rule.\nRULING 4\nThird rule.\nRuling 5: Fourth rule.";
        assert_eq!(recorded_chair_ruling_count(mixed), 4);
        assert_eq!(
            spec_ruling_items(mixed)
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            vec!["C1", "D1", "R4", "R5"]
        );
        assert_eq!(ruling_paragraph_id("Text mentions C3. inline"), None);
        assert_eq!(ruling_paragraph_id("1. Ordinary list"), None);
        let guidance = owner_loop_answer_guidance(&c_answer, &options).unwrap();
        let folded = fold_refire_ruling_sources(vec![
            ("old".into(), guidance),
            ("new".into(), "C3. Replacement authority.".into()),
        ]);
        let body = folded
            .iter()
            .map(|(_, body)| body.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        assert!(!body.contains("C3. Binding consumer rule 3."));
        assert!(body
            .contains("C4. Binding consumer rule 4.\n1. A body step mentions C3. mid-sentence."));
        assert_eq!(recorded_chair_ruling_count(&body), 13);
    }

    const PREFIXED_CONTINUE_ANSWER: &str = "1 - continue 1 more round. The aggregator's own read says the remaining 9 are small recipe gaps with one clear replacement each and none needs a fact from the owner — that is the kind of work a short round can finish, unlike round 3's two competing menus. The trajectory tick up (3→7→9) after the rulings landed reads as the rulings exposing follow-on gaps in already-marked sections rather than divergence, and chair supply is empty. If the next round does not fold clean, park it and I will rule on whatever is left; do not start a second continuation without asking.";

    const PREFIXED_PARK_WITH_RULINGS: &str = "3. (park for chair rulings). Rulings follow, settling the owner-dependent finding and adding one kitchen ruling that arrived after the clarify window closed; put both into the refire. RULING 1 (photo reading): a recipe may use any photo from its own folder because the cook could already paste the same picture into the text. Copy policy: a photo is read exactly once when it is added. RULING 2 (shopping list): an unfinished list has no total; unfinished lists are not saved, and merging begins only when the list is done. RULING 3 (old menus): removed dishes show as past dishes, clearly different from dishes one can still cook.";

    fn finding(section: &str, detail: &str) -> SpecFinding {
        SpecFinding {
            id: None,
            category: SpecFindingCategory::Coherence,
            detail: detail.to_string(),
            blocking: true,
            section: Some(section.to_string()),
            evidence_need: None,
        }
    }

    fn assessment(
        trajectory: Vec<u32>,
        chair_supply: Vec<&str>,
        verdict: Verdict,
        continue_rounds: Option<u32>,
    ) -> Value {
        serde_json::to_value(ConvergenceAssessment {
            trajectory,
            novelty_rate: 0.5,
            chair_supply: Some(chair_supply.into_iter().map(str::to_string).collect()),
            verdict,
            continue_rounds,
            read: "The remaining blockers require an owner decision before the panel spends another round."
                .to_string(),
            unknown_fields: BTreeMap::new(),
        })
        .unwrap()
    }

    /// The aggregator cites the ids it wrote into its own findings (F1, f2,
    /// OWNER-1) or a bare number; the ledger names findings by position. Every
    /// such citation must resolve to the positional id instead of earning a
    /// reask, and a citation that matches nothing still reasks by name.
    #[test]
    fn chair_supply_citations_translate_to_positional_ids() {
        let mut findings = vec![
            finding("intent", "Title one"),
            finding("constraints", "Title two"),
            finding("interfaces", "Title three"),
        ];
        findings[0].id = Some("f1".to_string());
        findings[1].id = Some("OWNER-1".to_string());
        findings[2].id = Some("F3".to_string());
        let known = vec![
            "intent".to_string(),
            "constraints".to_string(),
            "interfaces".to_string(),
        ];
        let context = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["F1", "owner-1", "3"],
                Verdict::Continue,
                Some(2),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect("model-authored ids and bare numbers resolve to ledger ids");
        assert_eq!(
            context.assessment.chair_supply.as_deref(),
            Some(
                &[
                    "finding-1".to_string(),
                    "finding-2".to_string(),
                    "finding-3".to_string()
                ][..]
            )
        );
        let unknown = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["F9"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect_err("a citation that matches no finding still reasks");
        assert!(unknown.contains("F9"), "{unknown}");
    }

    /// The finding shape shows the model no id field, so it can label findings in
    /// the text (`[F-ARCH-LAYOUT] ...`) and cite that label, or cite
    /// `<section>:<slug of the detail>`. Both are the model's own names.
    #[test]
    fn stamped_chair_supply_ids_resolve_across_own_finding_offset() {
        let findings = vec![
            finding("intent", "Own one"),
            finding("constraints", "Own two"),
            finding("interfaces", "Slot zero"),
            finding("acceptance_criteria", "Slot one"),
        ];
        let stamped_ids = vec![
            None,
            None,
            Some("slot0#1".to_string()),
            Some("slot1#1".to_string()),
        ];
        let known = vec![
            "intent".to_string(),
            "constraints".to_string(),
            "interfaces".to_string(),
            "acceptance_criteria".to_string(),
        ];
        let context = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["slot1#1", "own#2"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &stamped_ids,
            &known,
        )
        .expect("stamped member and own ids resolve against the combined ledger");
        assert_eq!(
            context.assessment.chair_supply.as_deref(),
            Some(&["finding-4".to_string(), "finding-2".to_string()][..])
        );

        let refusal = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["slot9#1"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &stamped_ids,
            &known,
        )
        .expect_err("an unstamped slot citation must still reask");
        assert!(refusal.contains("slot9#1"), "{refusal}");
        assert!(
            refusal.contains("stamped finding ids carried this round: slot0#1, slot1#1 (2 total)"),
            "{refusal}"
        );

        // `own#k` counts positions among the aggregator's own findings only:
        // `own#3` names a third own finding this reply does not have, and must
        // not fall onto the member finding that happens to sit third in the
        // combined vector.
        let refusal = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["own#3"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &stamped_ids,
            &known,
        )
        .expect_err("own#k past the aggregator's own findings must reask");
        assert!(refusal.contains("own#3"), "{refusal}");

        let eleven = (1..=11)
            .map(|position| Some(format!("slot0#{position}")))
            .collect::<Vec<_>>();
        assert_eq!(
            stamped_finding_ids_summary(&eleven),
            "stamped finding ids carried this round: slot0#1, slot0#2, slot0#3, slot0#4, slot0#5, slot0#6, slot0#7, slot0#8, slot0#9, slot0#10 (11 total)"
        );
    }

    #[test]
    fn chair_supply_citations_resolve_bracketed_labels_and_section_slugs() {
        let findings = vec![
            finding(
                "constraints",
                "[F-ARCH-LAYOUT] Blocking and unresolvable without the owner.",
            ),
            finding(
                "constraints",
                "Fallback id adoption side and unresolved slot threshold: two reviewers disagree.",
            ),
            finding("intent", "[F-VOCAB] Ruled and applied."),
        ];
        let known = vec!["intent".to_string(), "constraints".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec![
                    "F-ARCH-LAYOUT",
                    "constraints:fallback-id-adoption-side-and-unresolved-slot-threshold",
                ],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect("bracketed labels and section:slug citations resolve to ledger ids");
        assert_eq!(
            context.assessment.chair_supply.as_deref(),
            Some(&["finding-1".to_string(), "finding-2".to_string()][..])
        );
        // A slug under the wrong section is not that finding.
        let wrong_section = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["intent:fallback-id-adoption-side"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect_err("a slug under another section matches nothing and reasks");
        assert!(
            wrong_section.contains("intent:fallback-id-adoption-side"),
            "{wrong_section}"
        );
    }

    /// Two more citation forms: a slug that keeps an identifier's underscore
    /// (`frost-bed_id-coverage-unmeasured`, where this slugger writes `bed-id`), and the
    /// package's own round-positional label (`r2#11`).
    #[test]
    fn chair_supply_citations_resolve_underscored_slugs_and_round_positions() {
        let findings = vec![
            finding(
                "constraints",
                "Frost bed_id coverage unmeasured: the plan has no winter sample.",
            ),
            finding("intent", "Second finding."),
        ];
        let known = vec!["intent".to_string(), "constraints".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["constraints:frost-bed_id-coverage-unmeasured", "r2#2"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect("underscored slugs and r<round>#<n> resolve to ledger ids");
        assert_eq!(
            context.assessment.chair_supply.as_deref(),
            Some(&["finding-1".to_string(), "finding-2".to_string()][..])
        );
        let out_of_range = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["r2#11"],
                Verdict::Continue,
                Some(1),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .expect_err("a position past the ledger still reasks");
        assert!(out_of_range.contains("r2#11"), "{out_of_range}");
    }

    #[test]
    fn chair_supply_escalation_ask_body_names_copy_ready_refire_command_for_campaign() {
        let findings = vec![
            finding("intent", "Title one\nfull finding body must stay out"),
            finding("constraints", "Title two"),
            finding("interfaces", "Title three"),
        ];
        let known = vec![
            "intent".to_string(),
            "constraints".to_string(),
            "interfaces".to_string(),
        ];
        let context = parse_owner_loop_assessment(
            Some(&assessment(
                Vec::new(),
                vec!["finding-1", "finding-2"],
                Verdict::Continue,
                Some(2),
            )),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap();
        let action = owner_loop_boundary_action(&context, 3, None, None, None);
        assert_eq!(
            action,
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(MechanicalTrigger::ChairSupplyMajority.name().to_string()),
                unexpired_grant_through: None,
            }
        );
        let ask = render_owner_loop_escalation_ask(
            "ct_owner_loop",
            3,
            &context,
            &findings,
            Some(MechanicalTrigger::ChairSupplyMajority.name()),
            None,
            Path::new("/tmp/report.md"),
            None,
        );
        assert!(ask.contains("1. continue 2 more rounds"));
        assert!(ask.contains("2. fold and mint as-is"));
        assert!(ask.contains(
            "3. park for chair rulings (parks until YOU fire: work(action=\"spec\", id=\"ct_owner_loop\") - rulings in your answer auto-import; optional rounds in prompt front matter)"
        ));
        assert!(ask.contains("finding-1 — Title one"));
        assert!(!ask.contains("full finding body"));
    }

    /// The owner-loop ask labels what each count counts: blocking findings after
    /// duplicates are merged, blocking findings as filed, every finding filed
    /// (including the ones the module's own checks add), and that non-blocking
    /// findings are never merged. The aggregator's read is marked as its own
    /// words, because it is written before the module adds its findings and its
    /// numbers routinely differ from the module's.
    #[test]
    fn owner_loop_ask_labels_merged_filed_and_mechanical_finding_counts() {
        let blocking = |detail: &str| SpecFinding {
            section: Some("design / d-07".to_string()),
            ..finding("design", detail)
        };
        let mut findings = vec![
            blocking("The design omits an explicit retry state transition, so recovery cannot distinguish retry from completion in the worker protocol."),
            blocking("Recovery cannot distinguish retry from completion because the design lacks an explicit retry state transition."),
            blocking("The design does not name the owner who approves a rollback after a rejected artifact."),
            SpecFinding {
                blocking: false,
                ..finding("design", "A clearer diagram would help.")
            },
        ];
        findings.push(SpecFinding {
            category: SpecFindingCategory::ScopeHonesty,
            ..finding(
                "slice_plan",
                &format!("{SPEC_MECHANICAL_SLICE_PLAN_REJECTION_PREFIX}fence overlap: src/**"),
            )
        });
        let known = vec!["design".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(Vec::new(), Vec::new(), Verdict::Escalate, None)),
            &[],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap();
        assert_eq!(
            context.ledger.blocking_cluster_count(),
            3,
            "the two retry findings merge"
        );
        let ask = render_owner_loop_escalation_ask(
            "ct_owner_loop",
            2,
            &context,
            &findings,
            None,
            None,
            Path::new("/tmp/report.md"),
            None,
        );
        assert!(
            ask.contains(
                "\nFindings: 3 distinct blocking after merging duplicate blocking findings (4 blocking as filed); 5 filed in all, including 1 mechanical (added by the module's own checks); non-blocking findings are not merged\n"
            ),
            "{ask}"
        );
        assert!(
            ask.contains("\nAggregator read (the aggregator's own words; any counts in it are its own, not the module's): "),
            "{ask}"
        );
        assert!(
            ask.contains("\nTrajectory (distinct blocking findings per round): "),
            "{ask}"
        );
        // A finding that only quotes the mechanical wording is not mechanical:
        // the module's findings carry no model-given id.
        let quoted = SpecFinding {
            id: Some("F1".to_string()),
            ..findings[4].clone()
        };
        assert!(is_mechanical_spec_finding(&findings[4]));
        assert!(!is_mechanical_spec_finding(&quoted));
        assert!(!is_mechanical_spec_finding(&findings[0]));
    }

    #[test]
    fn park_answer_ack_names_ruling_count_and_copy_ready_refire_command_for_campaign() {
        let count = recorded_chair_ruling_count(PREFIXED_PARK_WITH_RULINGS);
        assert_eq!(count, 1);
        assert_eq!(
            recorded_chair_ruling_count("RULING 1: first. See RULING 1. RULING 2: second."),
            1
        );
        let ack = render_owner_loop_park_ack("ct_ack_campaign", count);
        // Refire treats prose without R-id paragraphs as one indivisible ruling.
        assert!(ack.contains("Chair rulings recorded from this answer: 1."));
        assert!(ack.contains("work(action=\"spec\", id=\"ct_ack_campaign\")"));
    }

    #[test]
    fn refire_rulings_keep_all_owner_answers_newest_last_and_file_last() {
        let answer = |seq: i64, text: &str| SpecDecisionRecord {
            campaign_id: "ct_ruling_order".to_string(),
            round_index: seq,
            seq,
            kind: SpecDecisionKind::OwnerAnswer,
            edition: format!("edition-{seq}"),
            verdict: Some(SpecDecisionVerdict::Escalate),
            trigger: Some("owner_answer".to_string()),
            trajectory_json: "[]".to_string(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".to_string(),
            section_citations_json: "[]".to_string(),
            payload_text: json!({"decision":"park", "answer":text}).to_string(),
            actor: "owner".to_string(),
            created_at_ms: seq,
        };
        let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../prefrontal-core-module/tests/fixtures/spec-refire-rulings/views-r2.md");
        let rulings = spec_refire_rulings(
            fixture_path.to_str(),
            &[
                answer(1, "the older recorded answer"),
                answer(2, "the newest recorded answer"),
            ],
        )
        .unwrap();
        assert_eq!(rulings.counts.records, 2);
        let body = rulings.body.unwrap();
        let older = body.find("the older recorded answer").unwrap();
        let newer = body.find("the newest recorded answer").unwrap();
        let file = body.find("supplied chair rulings file").unwrap();
        assert!(older < newer && newer < file, "ruling source order: {body}");
        assert!(body.contains("Q17 WEATHER NOTES"));
    }

    #[test]
    fn escalation_parked_wake_names_copy_ready_refire_command_for_campaign() {
        let wake = render_owner_loop_escalation_wake(
            "ct_wake_campaign",
            2,
            "owner-loop-ct_wake_campaign-r2",
            None,
        );
        assert!(wake.contains("owner-loop-ct_wake_campaign-r2"));
        assert!(wake.contains("work(action=\"spec\", id=\"ct_wake_campaign\")"));
    }

    #[test]
    fn dropping_shared_seat_honesty_renderer_reddens_all_owner_round_surfaces() {
        let seating = SpecRoundSeatHonesty {
            replacements: String::new(),
            requested: 4,
            seated: 2,
            prior_seated: Some(4),
        };
        let seat_line = "seated 2 of 4 requested (size_reduced)";
        assert_eq!(
            render_spec_round_seat_honesty(Some(&seating), false),
            seat_line
        );
        assert_eq!(
            render_spec_round_seat_honesty(Some(&seating), true),
            format!(
                "{seat_line}\nfinding counts are not comparable across rounds with different seat counts"
            )
        );

        let context = continue_context(&[2]);
        let findings = vec![finding("intent", "One")];
        let ask = render_owner_loop_escalation_ask(
            "ct_size_reduced",
            3,
            &context,
            &findings,
            None,
            None,
            Path::new("/tmp/report.md"),
            Some(&seating),
        );
        let wake = render_owner_loop_escalation_wake(
            "ct_size_reduced",
            3,
            "owner-loop-ct_size_reduced-r3",
            Some(&seating),
        );
        assert!(ask.contains(seat_line), "ask: {ask}");
        assert!(wake.contains(seat_line), "wake: {wake}");

        let full_width = SpecRoundSeatHonesty {
            replacements: String::new(),
            requested: 4,
            seated: 4,
            prior_seated: Some(4),
        };
        assert_eq!(
            render_spec_round_seat_honesty(Some(&full_width), false),
            "",
            "equal seating must not add a healthy-round seat line"
        );
        assert_eq!(
            render_spec_round_seat_honesty(Some(&full_width), true),
            "",
            "equal seating must not add a comparability caveat"
        );
        let healthy_ask = render_owner_loop_escalation_ask(
            "ct_full_width",
            3,
            &context,
            &findings,
            None,
            None,
            Path::new("/tmp/report.md"),
            Some(&full_width),
        );
        assert!(!healthy_ask.contains("size_reduced"), "ask: {healthy_ask}");
        assert!(!healthy_ask.contains("seated 4 of 4"), "ask: {healthy_ask}");
    }

    #[test]
    fn spec_round_seating_line_names_package_replacements() {
        let reason = "package 227000 tokens exceeds p/small ceiling 210000 tokens";
        let meta = json!({"replacements": [{"slot": 0, "replacedRouteKey": "p/small", "replacementRouteKey": "p/large", "reason": reason}]}).to_string();
        let seating = SpecRoundSeatHonesty {
            requested: 2,
            seated: 2,
            prior_seated: Some(2),
            replacements: package_replacement_text(Some(&meta)),
        };
        assert_eq!(
            render_spec_round_seat_honesty(Some(&seating), true),
            format!("Panel seating: p/small -> p/large ({reason})")
        );
    }

    #[test]
    fn spec_frozen_seating_uses_policy_width_not_classifier_or_seated_count() {
        let rt = runtime();
        let id = "ct-spec-policy-width";
        let now = now_ms();
        create_test_campaign(&rt, id, now);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET round=0,classified_plan_json=?2 WHERE consult_id=?1", rusqlite::params![id,
            json!({"schema": 1, "class": "SPEC", "evidence_mode": "shared", "execution_mode": "vocabulary-restricted", "panel_spec": {"size": 6, "iq_floor": 70}, "gather": false}).to_string()]).unwrap();
        conn.execute("INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,selection_meta_json,created_at) VALUES (?1,0,?2,'[]','policy-seats',0,?3,?4)", rusqlite::params![id,
            json!([{"routeKey": "mock/a"}, {"routeKey": "mock/b"}]).to_string(),
            json!({"selection": "class_policy", "width": 4, "floor": 80}).to_string(), now]).unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let seating = spec_round_seat_honesty(&snapshot, &[], None).unwrap();
        assert_eq!((seating.requested, seating.seated), (4, 2));
        assert_eq!(
            render_spec_round_seat_honesty(Some(&seating), false),
            "seated 2 of 4 requested (size_reduced)"
        );
        let panel = json!([{"routeKey": "mock/a"}, {"routeKey": "mock/b"}, {"routeKey": "mock/c"}, {"routeKey": "mock/d"}]);
        conn.execute(
            "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, panel.to_string()],
        )
        .unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let seating = spec_round_seat_honesty(&snapshot, &[], None).unwrap();
        assert_eq!((seating.requested, seating.seated), (4, 4));
        assert_eq!(render_spec_round_seat_honesty(Some(&seating), false), "");
    }

    #[test]
    fn supersession_correction_distinguishes_failed_successor_from_mint_refusal() {
        let source = "ct_fa4e0000-0000-4000-8000-000000000022";
        let successor = "ct_fa4e0000-0000-4000-8000-000000000019";
        let failed = render_spec_supersession_correction(
            source,
            Some((
                successor,
                CampaignPhase::Failed,
                Some("spec_panel_exhausted"),
            )),
        );
        assert!(failed.contains(&format!(
            "Successor {successor} has since failed (spec_panel_exhausted): the source {source} is authoritative again"
        )));
        assert!(failed.contains(&render_spec_refire_command(source)));

        let refused = render_spec_supersession_correction(source, None);
        assert!(
            refused.contains("No successor was created because the refire was refused before mint")
        );
        assert!(refused.contains(&format!("source {source} remains authoritative")));
        assert!(refused.contains(&render_spec_refire_command(source)));
        assert_ne!(failed, refused);

        let live = render_spec_supersession_correction(
            source,
            Some((successor, CampaignPhase::Fanout, None)),
        );
        assert!(live.contains(&format!("superseded by {successor}, no action needed")));
        assert!(!live.contains(&render_spec_refire_command(source)));
    }

    #[test]
    fn continue_with_rising_trajectory_is_overridden_and_names_trigger() {
        let findings = vec![
            finding("intent", "One"),
            finding("constraints", "Two"),
            finding("interfaces", "Three"),
        ];
        let known = vec![
            "intent".to_string(),
            "constraints".to_string(),
            "interfaces".to_string(),
        ];
        let context = parse_owner_loop_assessment(
            Some(&assessment(vec![1, 2], vec![], Verdict::Continue, Some(2))),
            &[1, 2],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap();
        let grant = OwnerContinueGrant {
            decision: "continue".to_string(),
            rounds: 8,
            through_round: 10,
        };
        assert_eq!(
            owner_loop_boundary_action(&context, 3, Some(&grant), None, None),
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(MechanicalTrigger::RisingTrajectory.name().to_string()),
                unexpired_grant_through: Some(10),
            }
        );
    }

    /// A FOLD_AND_MINT verdict over an open non-chair-supply blocker keeps the
    /// reply and continues one round instead of re-asking for the verdict word;
    /// the read names the module downgrade and the boundary action is Continue.
    #[test]
    fn fold_and_mint_over_open_blocker_downgrades_to_one_continue_round() {
        let findings = vec![finding("intent", "One")];
        let known = vec!["intent".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(vec![3, 2], vec![], Verdict::FoldAndMint, None)),
            &[3, 2],
            &findings,
            &[Some("R1-F1".to_owned())],
            &known,
        )
        .expect("the fold is usable; only the verdict was wrong");
        assert_eq!(context.assessment.verdict, Verdict::Continue);
        assert_eq!(context.assessment.continue_rounds, Some(1));
        assert!(context
            .assessment
            .read
            .contains("module downgrade fold_with_open_blocker"));
        assert!(
            context
                .assessment
                .read
                .contains("blocking findings (R1-F1)"),
            "the owner must see which findings are open: {}",
            context.assessment.read
        );
        assert_eq!(
            owner_loop_boundary_action(&context, 4, None, None, None),
            OwnerLoopBoundaryAction::Continue
        );
    }

    /// The round cap is a boundary the owner loop honors: a CONTINUE verdict at
    /// the cap escalates to the owner instead of spending another round, a live
    /// owner continue grant is the one thing that carries past it, and under
    /// the cap the verdict stands. Before this the cap forced a final pass only
    /// with the owner loop off, so a campaign whose aggregator kept answering
    /// CONTINUE ran until the strike ladder or the owner stopped it.
    #[test]
    fn round_cap_under_the_owner_loop_hands_the_decision_to_the_owner() {
        let findings = vec![finding("intent", "One")];
        let known = vec!["intent".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(vec![3, 2], vec![], Verdict::Continue, Some(1))),
            &[3, 2],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap();
        let at_cap = Some(SpecRoundCap {
            rounds_used: 4,
            cap: 4,
        });
        assert_eq!(
            owner_loop_boundary_action(&context, 3, None, None, at_cap),
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(SPEC_ROUND_CAP_REACHED.to_string()),
                unexpired_grant_through: None,
            }
        );
        let under_cap = Some(SpecRoundCap {
            rounds_used: 3,
            cap: 4,
        });
        assert_eq!(
            owner_loop_boundary_action(&context, 2, None, None, under_cap),
            OwnerLoopBoundaryAction::Continue
        );
        let grant = OwnerContinueGrant {
            decision: "continue".to_string(),
            rounds: 2,
            through_round: 5,
        };
        assert_eq!(
            owner_loop_boundary_action(&context, 3, Some(&grant), None, at_cap),
            OwnerLoopBoundaryAction::Continue,
            "an owner grant is the one thing that carries a campaign past its cap"
        );
    }

    #[test]
    fn owner_continue_two_runs_two_boundaries_then_reassesses() {
        let findings = vec![finding("intent", "One")];
        let known = vec!["intent".to_string()];
        let context = parse_owner_loop_assessment(
            Some(&assessment(vec![3, 2], vec![], Verdict::Continue, Some(2))),
            &[3, 2],
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap();
        let grant = OwnerContinueGrant {
            decision: "continue".to_string(),
            rounds: 2,
            through_round: 5,
        };
        assert_eq!(
            owner_loop_boundary_action(&context, 4, Some(&grant), None, None),
            OwnerLoopBoundaryAction::Continue
        );
        assert_eq!(
            owner_loop_boundary_action(&context, 5, Some(&grant), None, None),
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(OWNER_CONTINUE_GRANT_EXHAUSTED.to_string()),
                unexpired_grant_through: None,
            }
        );
    }

    /// A CONTINUE assessment over one blocking finding; the emitted claim
    /// copies the supplied prefix and appends this round's count (one
    /// blocking cluster).
    fn continue_context(prefix: &[u32]) -> OwnerLoopAssessmentContext {
        let findings = vec![finding("intent", "One")];
        let known = vec!["intent".to_string()];
        parse_owner_loop_assessment(
            Some(&assessment(
                prefix.to_vec(),
                vec![],
                Verdict::Continue,
                Some(2),
            )),
            prefix,
            &findings,
            &vec![None; findings.len()],
            &known,
        )
        .unwrap()
    }

    #[test]
    fn owner_loop_on_boundary_never_records_budget_trigger_vocabulary() {
        let runtime = runtime();
        let campaign_id = "ct_owner_loop_no_budget_trigger";
        let now = now_ms();
        create_test_campaign(&runtime, campaign_id, now);
        let context = continue_context(&[2]);
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET effective_config_json=?2 WHERE consult_id=?1",
                rusqlite::params![
                    campaign_id,
                    json!({
                        "spec": {
                            "ownerLoop": true,
                            "budget": {"max_spend_micro_usd": 1, "max_wall_ms": 1}
                        }
                    })
                    .to_string()
                ],
            )
            .unwrap();
        drop(connection);
        assert_eq!(
            owner_loop_boundary_action(&context, 3, None, None, None),
            OwnerLoopBoundaryAction::Continue
        );
        runtime
            .campaign
            .record_owner_loop_assessment_and_verdict(
                runtime.campaign_ports(),
                campaign_id,
                3,
                &context.assessment,
                now,
            )
            .unwrap();
        runtime
            .campaign
            .record_owner_loop_override(
                runtime.campaign_ports(),
                campaign_id,
                3,
                &context,
                MechanicalTrigger::RisingTrajectory.name(),
                now,
            )
            .unwrap();

        let triggers = runtime
            .store
            .list_spec_decisions(campaign_id)
            .unwrap()
            .into_iter()
            .filter_map(|decision| decision.trigger)
            .collect::<Vec<_>>();
        assert_eq!(
            triggers,
            vec![MechanicalTrigger::RisingTrajectory.name().to_string()]
        );
        assert!(
            triggers.iter().all(|trigger| !trigger.contains("budget")),
            "owner-loop decisions must not use budget triggers: {triggers:?}"
        );
    }

    fn seed_prefixed_owner_answer(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        answer: &str,
        now: i64,
    ) -> String {
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        create_test_campaign(runtime, campaign_id, now);
        let context = continue_context(&[3, 2]);
        runtime
            .campaign
            .record_owner_loop_assessment_and_verdict(
                runtime.campaign_ports(),
                campaign_id,
                5,
                &context.assessment,
                now,
            )
            .unwrap();
        let ask_id = format!("owner-loop-{campaign_id}-r5");
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "INSERT INTO ask_requests
                 (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
                  owner_instance_id,question,blocking,asked_at,answer,answered_by)
                 VALUES (?1,'parent_session',?2,?2,'ses_aft_owner','broca',
                         'Continue the foreign-project campaign?',1,?3,?4,'ses_aft_owner')",
                rusqlite::params![ask_id, campaign_id, now - 1_000, answer],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE consult SET consult_kind='spec',phase='fanout',round=6,
                     caller_session='ses_aft_owner',caller_directory='/projects/aft'
                 WHERE consult_id=?1",
                rusqlite::params![campaign_id],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET phase='fanout',round_cursor=6,
                     holding_reason='escalation_parked' WHERE campaign_id=?1",
                rusqlite::params![campaign_id],
            )
            .unwrap();
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        ask_id
    }

    #[test]
    fn garden_worker_ask_with_refire_option_accepts_label_prefixed_answer() {
        let rt = runtime();
        let id =
            seed_prefixed_owner_answer(&rt, "ct_ask_scope", "park for chair rulings", now_ms());
        let mut ask = AskStore::get(rt.store.as_ref(), &id).unwrap().unwrap();
        ask.request_id = prefrontal_core::campaign::SpecRefireParkAsk::RulingApplication
            .request_id(&ask.asker_session_id);
        let label = "supply corrected rulings and refire";
        ask.options = serde_json::from_value(json!([{ "label": label }])).unwrap();
        let answer = format!("{label}: target/scratch/store-core.db");
        assert!(
            matches!(
                spec_recovery_answer(&ask, &answer),
                Some(SpecRecoveryAnswer::Refire { .. })
            ),
            "real recovery asks still require a refire"
        );
        ask.request_id = "ask-worker-store-snapshot".into();
        ask.asker_session_id = "ses_worker".into();
        assert_eq!(
            spec_recovery_answer(&ask, &answer),
            None,
            "worker options are not campaign controls"
        );
    }

    #[tokio::test]
    async fn garden_inline_refire_controls_and_fences_record_only_leftover_prose() {
        use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::{
            GARDEN_PARKED_RULING, GARDEN_REFIRE_PROSE,
        };
        use prefrontal_campaign::spec::runtime::{
            SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION, SPEC_UNLABELLED_GUIDANCE_ID,
        };
        let fence = format!(
            "```append-section{}",
            GARDEN_PARKED_RULING
                .split_once("```append-section")
                .unwrap()
                .1
        );
        let slice_order = "S2 runs before S4.";
        // A mention of the next slice plan doesn't make the legend guidance
        // plan-only. Only a complete slice-order directive stays out of the fold.
        for (case, body, records_guidance, folds_guidance) in [
            ("controls only", String::new(), false, false),
            ("fence only", fence.clone(), false, false),
            (
                "legend prose only",
                GARDEN_REFIRE_PROSE.to_string(),
                true,
                true,
            ),
            (
                "legend prose before fence",
                format!("{GARDEN_REFIRE_PROSE}\n\n{fence}"),
                true,
                true,
            ),
            (
                "legend prose after fence",
                format!("{fence}\n\n{GARDEN_REFIRE_PROSE}"),
                true,
                true,
            ),
            ("slice order only", slice_order.to_string(), true, false),
        ] {
            let rt = runtime();
            let source = "ct_garden_inline";
            let answer = format!("park for chair rulings\n\n{GARDEN_PARKED_RULING}");
            seed_prefixed_owner_answer(&rt, source, &answer, now_ms());
            seed_frozen_spec_aggregator(&rt, source);
            let path = rt.core_ctx.project_root.join("garden-inline.md");
            std::fs::write(
                &path,
                crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
            )
            .unwrap();
            let validated = validate_spec_draft_snapshot_for_fire(
                path.clone(),
                crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                    .as_bytes()
                    .to_vec(),
                None,
                true,
            )
            .unwrap();
            let document = spec_document_from_draft(&validated);
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3 WHERE campaign_id=?1",
                rusqlite::params![
                    source,
                    serde_json::to_string(&document).unwrap(),
                    path.to_string_lossy()
                ],
            )
            .unwrap();
            drop(conn);
            let mut params: AthenaConsultParams =
                serde_json::from_value(refire_fixture_params(&rt, source, false)).unwrap();
            params.inline_refire_rulings = Some(format!("---\nrounds: 0\n---\n{body}"));
            let receipt = rt
                .campaign
                .spec_runtime_spec_refire_command_seam(rt.owned_campaign_ports(), params)
                .await
                .unwrap();
            assert_eq!(
                receipt.get("rulingRecordings").is_some(),
                records_guidance,
                "{case}: {receipt}"
            );
            let successor = receipt["consultId"].as_str().unwrap();
            let consult = rt.store.get_consult(successor).unwrap().unwrap();
            assert!(spec_is_mint_only_refire(&consult));
            let decisions = rt.store.list_spec_decisions(source).unwrap();
            let inline = decisions
                .iter()
                .filter(|d| {
                    d.trigger
                        .as_deref()
                        .is_some_and(|t| t.contains("work prompt"))
                })
                .collect::<Vec<_>>();
            assert_eq!(inline.len(), usize::from(!body.is_empty()));
            if let Some(record) = inline.first() {
                assert_eq!(record.payload_text, body.trim_end());
            }
            let draft = rt
                .store
                .get_spec_draft_snapshot(successor)
                .unwrap()
                .unwrap();
            let validated = validate_spec_draft_snapshot_for_fire(
                draft.draft_path.into(),
                draft.draft_bytes,
                None,
                true,
            )
            .unwrap();
            let projected = spec_document_from_draft(&validated);
            let plan = spec_ruling_plan(&projected).unwrap();
            assert_eq!(
                plan.apply(&projected).sections["constraints"]
                    .matches("Map legend (ruling R1)")
                    .count(),
                1
            );
            if folds_guidance {
                assert!(
                    plan.ordinary.contains(GARDEN_REFIRE_PROSE),
                    "{case}: {}",
                    plan.ordinary
                );
            } else {
                assert!(plan.ordinary.is_empty(), "{case}: {}", plan.ordinary);
            }
            if body == slice_order {
                assert_eq!(
                    plan.dispositions[SPEC_UNLABELLED_GUIDANCE_ID],
                    SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION
                );
            }
            assert!(!plan.ordinary.contains("rounds: 0"));
        }
    }

    /// An owner-loop park the owner answered with park (or that expired into a coerced
    /// park) has no next step of its own, so without an end it would sit in fanout
    /// reading as running. Once a day passes without a refire, the fanout drive ends it
    /// with a reason naming the answer and one owner notice. A park still waiting on its
    /// open ask keeps waiting: the owner has something to act on.
    #[tokio::test]
    async fn an_answered_or_expired_owner_park_ends_the_campaign_and_an_open_one_waits() {
        for (index, (answer, expired, reason)) in [
            (
                Some("park for chair rulings"),
                false,
                Some("owner_parked_for_rulings"),
            ),
            (None, true, Some("owner_park_ask_expired")),
            (None, false, None),
        ]
        .into_iter()
        .enumerate()
        {
            let rt = runtime();
            let id = format!("ct_owner_park_end_{index}");
            let now = now_ms();
            let ask_id = seed_prefixed_owner_answer(&rt, &id, answer.unwrap_or("unused"), now);
            if answer.is_none() {
                let wait_until = if expired { now - 1 } else { now + 3_600_000 };
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                    "UPDATE ask_requests SET answer=NULL,answered_at=NULL,answered_by=NULL,silence_policy_json=?2 WHERE request_id=?1",
                    rusqlite::params![ask_id, json!({"mode":"veto_window","waitUntil":wait_until,"effectiveAutonomy":0.0}).to_string()],
                ).unwrap();
            }
            let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            // The first drive records the answer (or the expiry); the owner then
            // has a day to refire over the park before it ends.
            let reads = rt.store.spec_decision_read_counts_for_tests();
            assert!(
                !rt.campaign
                    .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                "{id}"
            );
            if answer.is_none() && !expired {
                assert_eq!(
                    rt.store.spec_decision_read_counts_for_tests(),
                    reads,
                    "unanswered veto must not hydrate decisions"
                );
            }
            assert_eq!(
                rt.store.get_consult(&id).unwrap().unwrap().phase,
                LifecyclePhase::Fanout,
                "{id}"
            );
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE ask_requests SET consumed_at=consumed_at-?2,auto_proceeded_at=auto_proceeded_at-?2 WHERE request_id=?1",
                rusqlite::params![ask_id, 25 * 60 * 60 * 1000_i64],
            ).unwrap();
            let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            let ended = rt
                .campaign
                .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap();
            let consult = rt.store.get_consult(&id).unwrap().unwrap();
            let campaign = rt.store.get_campaign(&id).unwrap().unwrap();
            let notices: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
                "SELECT COUNT(*) FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key')=?1",
                [format!("notify-consult-{id}")],
                |row| row.get(0),
            ).unwrap();
            match reason {
                Some(reason) => {
                    assert!(ended, "{id}");
                    assert_eq!(consult.phase, LifecyclePhase::Failed, "{id}");
                    assert_eq!(consult.terminal_reason.as_deref(), Some(reason), "{id}");
                    assert_eq!(campaign.holding_reason, None, "{id}");
                    assert_eq!(notices, 1, "{id}");
                }
                None => {
                    assert!(!ended, "{id}");
                    assert_eq!(consult.phase, LifecyclePhase::Fanout, "{id}");
                    assert_eq!(
                        campaign.holding_reason,
                        Some(SpecHoldingReason::EscalationParked),
                        "{id}"
                    );
                    assert_eq!(notices, 0, "{id}");
                }
            }
        }
    }

    fn set_owner_veto_window(
        rt: &ManagerRuntime,
        ask_id: &str,
        until: i64,
        answered_at: Option<i64>,
    ) {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE ask_requests SET asked_at=?2, answered_at=?3,
                answer=CASE WHEN ?3 IS NULL THEN NULL ELSE answer END,
                answered_by=CASE WHEN ?3 IS NULL THEN NULL ELSE answered_by END,
                silence_policy_json=?4 WHERE request_id=?1",
                rusqlite::params![
                    ask_id,
                    until - 24 * 60 * 60 * 1000,
                    answered_at,
                    json!({"mode":"veto_window","waitUntil":until,"effectiveAutonomy":0.0})
                        .to_string()
                ],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn an_answer_given_inside_the_veto_window_is_applied_after_the_window_ends() {
        for (index, (answer, expected)) in [
            ("continue 2 more rounds", "continue"),
            ("park for chair rulings", "park"),
            ("fold and mint as-is", "fold_and_mint"),
        ]
        .into_iter()
        .enumerate()
        {
            let rt = runtime();
            let id = format!("ct_r45_answered_in_window_{index}");
            let now = now_ms();
            let mut ask_id = seed_prefixed_owner_answer(&rt, &id, answer, now);
            if expected == "fold_and_mint" {
                let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
                conn.execute(
                    "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at)
                     VALUES (?1,?2,'{}',1,?3)",
                    rusqlite::params![id, format!("synthesis-{id}"), now],
                ).unwrap();
                let mint_ask = format!("owner-loop-{id}-mint-r5");
                conn.execute(
                    "UPDATE ask_requests SET request_id=?2 WHERE request_id=?1",
                    rusqlite::params![ask_id, mint_ask],
                )
                .unwrap();
                ask_id = mint_ask;
            }
            set_owner_veto_window(&rt, &ask_id, now - 1, Some(now - 3_600_000));
            let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            let drive = rt
                .campaign
                .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
                .await;
            let owner = rt
                .store
                .latest_spec_decision(&id, SpecDecisionKind::OwnerAnswer)
                .unwrap()
                .unwrap();
            assert_eq!(
                owner.actor, "campaign_owner",
                "{answer}: {drive:?}, {owner:?}"
            );
            let payload: Value = serde_json::from_str(&owner.payload_text).unwrap();
            assert_eq!(payload["decision"], expected, "{answer}");
            let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
            assert!(ask.consumed_at.is_some(), "{answer}");
            assert!(ask.auto_proceeded_at.is_none(), "{answer}");
            if expected == "park" {
                assert!(!drive.unwrap());
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE ask_requests SET consumed_at=consumed_at-?2 WHERE request_id=?1",
                        rusqlite::params![ask_id, 25 * 60 * 60 * 1000_i64],
                    )
                    .unwrap();
                let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
                assert!(rt
                    .campaign
                    .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap());
                let consult = rt.store.get_consult(&id).unwrap().unwrap();
                assert_eq!(
                    consult.terminal_reason.as_deref(),
                    Some("owner_parked_for_rulings")
                );
                let decisions = rt.store.list_spec_decisions(&id).unwrap();
                assert_eq!(
                    decisions
                        .iter()
                        .filter(|d| d.kind == SpecDecisionKind::OwnerAnswer)
                        .count(),
                    1
                );
            }
            assert_eq!(
                rt.store.get_campaign(&id).unwrap().unwrap().holding_reason,
                None,
                "{answer}"
            );
        }
    }

    #[tokio::test]
    async fn owner_loop_exact_replay_hydrates_only_the_matching_decision() {
        let rt = runtime();
        let id = "ct_point_decision_replay";
        let now = now_ms();
        create_test_campaign(&rt, id, now);
        let assessment = InsertSpecDecisionInput {
            campaign_id: id.into(),
            round_index: 6,
            kind: SpecDecisionKind::Assessment,
            verdict: None,
            trigger: None,
            trajectory_json: "[4,2]".into(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".into(),
            section_citations_json: "[]".into(),
            payload_text: "assessment".into(),
            actor: "aggregator".into(),
            created_at_ms: now,
        };
        for round in 0..6 {
            rt.store
                .insert_spec_decision(&InsertSpecDecisionInput {
                    round_index: round,
                    ..assessment.clone()
                })
                .unwrap();
        }
        let ports = rt.owned_campaign_ports();
        let initial = rt
            .campaign
            .record_spec_owner_loop_decision(ports.as_ref(), assessment.clone())
            .unwrap();
        let (lists, rows) = rt.store.spec_decision_read_counts_for_tests();
        let replay = InsertSpecDecisionInput {
            created_at_ms: now + 1,
            ..assessment.clone()
        };
        assert_eq!(
            rt.campaign
                .record_spec_owner_loop_decision(ports.as_ref(), replay)
                .unwrap(),
            initial
        );
        assert_eq!(
            rt.store.spec_decision_read_counts_for_tests(),
            (lists, rows + 1)
        );

        let changed = InsertSpecDecisionInput {
            payload_text: "changed assessment".into(),
            ..assessment
        };
        let next = rt
            .campaign
            .record_spec_owner_loop_decision(ports.as_ref(), changed)
            .unwrap();
        assert_eq!(next.seq, initial.seq + 1);
        assert_eq!(next.payload_text, "changed assessment");
        assert_eq!(
            rt.store.spec_decision_read_counts_for_tests(),
            (lists, rows + 1)
        );
    }

    #[tokio::test]
    async fn paused_campaign_applies_the_timely_answer_after_resume() {
        let rt = runtime();
        let id = "ct_paused_owner_veto";
        let pause = "paused-owner-veto";
        let now = now_ms();
        let until = now - 60_000;
        let ask_id = seed_prefixed_owner_answer(&rt, id, "continue 2 more rounds", now);
        set_owner_veto_window(&rt, &ask_id, until, None);
        assert!(rt
            .store
            .record_consult_pause(id, pause, "ses_aft_owner", "Hold review", until - 3_600_000)
            .unwrap());
        let reply = AskStore::persist_answer(
            rt.store.as_ref(),
            &ask_id,
            "continue 2 more rounds",
            until - 1,
        )
        .unwrap();
        assert!(matches!(
            reply,
            prefrontal_core::ask::PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
        assert!(ask.consumed_at.is_none());
        assert_eq!(ask.answered_at, Some(until - 1));

        rt.store.request_consult_resume(pause, now).unwrap();
        assert!(rt.store.complete_consult_resume(pause, &[], now).unwrap());
        let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
        assert_eq!(ask.silence_policy.unwrap().wait_until, Some(until));
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let decision = rt
            .store
            .latest_spec_decision(id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(decision.actor, "campaign_owner");
        assert_eq!(decision.verdict, Some(SpecDecisionVerdict::Continue));
        let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
        assert!(ask.consumed_at.is_some());
        assert_eq!(
            rt.store.get_campaign(id).unwrap().unwrap().holding_reason,
            None
        );
    }

    #[tokio::test]
    async fn owner_loop_counts_available_time_and_takes_an_answer_after_default_park() {
        const HOUR: i64 = 60 * 60_000;
        let rt = runtime();
        let id = "ct_late_owner_veto";
        let now = now_ms();
        let answer = "continue 2 more rounds";
        let ask_id = seed_prefixed_owner_answer(&rt, id, answer, now);
        let asked = now - 61 * HOUR;
        set_owner_veto_window(&rt, &ask_id, asked + 24 * HOUR, None);
        let ask = || AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();

        let sleep = [(asked + HOUR, now)];
        rt.store.record_head_awake_clock(Some(now), now, &sleep);
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        assert!(ask().auto_proceeded_at.is_none());

        rt.store.record_head_awake_clock(Some(now), now, &[]);
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        assert!(ask().auto_proceeded_at.is_some());
        let prompt =
            crate::manager_runtime::work_delivery_items::campaign_prompt_target(&rt.store, id)
                .unwrap()
                .unwrap();
        assert_eq!(prompt["ask_id"], ask_id);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE ask_requests SET auto_proceeded_at=?2 WHERE request_id=?1",
            rusqlite::params![ask_id, now - 25 * HOUR],
        )
        .unwrap();
        rt.store.record_head_awake_clock(Some(now), now, &sleep);
        assert!(!rt
            .campaign
            .end_spec_owner_loop_park_with_no_way_forward(rt.campaign_ports(), &snapshot)
            .await
            .unwrap());

        let reply = AskStore::persist_answer(rt.store.as_ref(), &ask_id, answer, now).unwrap();
        assert!(matches!(
            reply,
            prefrontal_core::ask::PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let decision = rt
            .store
            .latest_spec_decision(id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(decision.actor, "campaign_owner");
        assert_eq!(decision.verdict, Some(SpecDecisionVerdict::Continue));
        assert!(ask().consumed_at.is_some());
    }

    const LIVE_SHAPED_PARK_ANSWER: &str = "park for chair rulings\n\nChair rulings (binding):\n\nR1. Authorize the parity drop rule.\n\nR2. Preserve existing fingerprints.\n\nR3. Gate non-dropped cells.\n\nR4. Exclude Intel.\n\nProceed to one more review round.";

    #[tokio::test]
    async fn owner_loop_park_label_with_numbered_rulings_reaches_refire_review() {
        let rt = runtime();
        let source = "ct_park_label_numbered_rulings";
        let first = "30. Pins past the limit: keep excess evidence pins in the report.";
        let second = "31. Entorhinal facts for the status marker: keep the evidence timestamp.";
        let last = format!("{second}\n\nThen one round to confirm and mint.");
        let ruling_text = format!("{first}\n{last}");
        let answer = format!("park for chair rulings\n\n{ruling_text}");
        let ask_id = seed_prefixed_owner_answer(&rt, source, &answer, now_ms());
        let reply = owner_loop_answer_outcome(&rt.store, &ask_id, &answer).unwrap();
        seed_frozen_spec_aggregator(&rt, source);

        let draft = rt
            .core_ctx
            .project_root
            .join("park-label-numbered-rulings.md");
        let validated = validate_spec_draft_snapshot_for_fire(
            draft.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1' WHERE campaign_id=?1",
            rusqlite::params![source, serde_json::to_string(&document).unwrap(), draft.to_string_lossy()],
        ).unwrap();
        conn.execute(
            "INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)",
            rusqlite::params![source, json!({"schema": 1, "route": "spec", "class": "SPEC", "evidence_mode": "shared", "execution_mode": "vocabulary-restricted", "panel_spec": {"size": 1, "iq_floor": 0, "diversity": "family", "class": "SPEC"}, "gather": false}).to_string(), format!("{source}-classify"), now_ms()],
        ).unwrap();
        drop(conn);

        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, source, false),
            )
            .await
            .unwrap();
        assert!(AskStore::get(rt.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        let answer_decision = rt
            .store
            .latest_spec_decision(source, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        let payload: Value = serde_json::from_str(&answer_decision.payload_text).unwrap();
        assert_eq!(payload["decision"], "park");
        assert_eq!(payload["ruling_text"], ruling_text);

        let successor = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, successor).await;
        let snapshot = rt.store.get_consult_snapshot(successor).unwrap().unwrap();
        rt.campaign
            .inherit_refire_owner_decision(rt.campaign_ports(), &snapshot, false)
            .unwrap();
        let campaign = rt.store.get_campaign(successor).unwrap().unwrap();
        let decisions = rt.store.list_spec_decisions(successor).unwrap();
        let rulings = campaign_normative_rulings(&campaign, &decisions).unwrap();
        assert!(
            rulings
                .iter()
                .any(|r| r.id.ends_with("-ruling-30") && r.answer == first),
            "missing ruling 30: {rulings:?}"
        );
        assert!(
            rulings
                .iter()
                .any(|r| r.id.ends_with("-ruling-31") && r.answer == last),
            "missing ruling 31: {rulings:?}"
        );
        let draft = rt
            .store
            .get_spec_draft_snapshot(successor)
            .unwrap()
            .unwrap();
        let validated = validate_spec_draft_snapshot_for_fire(
            draft.draft_path.into(),
            draft.draft_bytes,
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let projected = spec_ruling_application_rulings(&document).unwrap();
        let items = spec_ruling_items(projected);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.rsplit('-').next().unwrap())
                .collect::<Vec<_>>(),
            ["R30", "R31"],
            "{projected}"
        );
        assert!(items[0].text.trim().ends_with(first), "{projected}");
        assert!(items[1].text.trim().ends_with(&last), "{projected}");
        assert!(
            reply.contains("Chair rulings recorded from this answer: 2."),
            "{reply}"
        );
        assert_eq!(receipt["recordedChairRulingItems"], 2, "{receipt}");
    }

    #[tokio::test]
    async fn owner_loop_fold_label_with_numbered_rulings_preserves_text_for_refire() {
        let rt = runtime();
        let source = "ct_fold_label_numbered_rulings";
        let ruling_text = "30. Preserve original pins.\n31. Record the evidence timestamp.";
        let answer = format!("FOLD and MINT as-is!\n\n{ruling_text}");
        let ask_id = seed_prefixed_owner_answer(&rt, source, &answer, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,'{}',1,?3)",
            rusqlite::params![source, format!("synthesis-{source}"), now_ms()],
        ).unwrap();
        let mint_ask_id = format!("owner-loop-{source}-mint-r5");
        conn.execute(
            "UPDATE ask_requests SET request_id=?2 WHERE request_id=?1",
            rusqlite::params![ask_id, mint_ask_id],
        )
        .unwrap();
        drop(conn);
        let reply = owner_loop_answer_outcome(&rt.store, &mint_ask_id, &answer).unwrap();
        let snapshot = rt.store.get_consult_snapshot(source).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let decision = rt
            .store
            .latest_spec_decision(source, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        let payload: Value = serde_json::from_str(&decision.payload_text).unwrap();
        assert_eq!(payload["decision"], "fold_and_mint");
        let campaign = rt.store.get_campaign(source).unwrap().unwrap();
        let decisions = rt
            .campaign
            .spec_refire_owner_answers(rt.campaign_ports(), &campaign)
            .unwrap();
        let ruling = decisions
            .iter()
            .find(|d| d.kind == SpecDecisionKind::SuppliedRuling)
            .unwrap();
        assert_eq!(ruling.payload_text, ruling_text);
        let refire = spec_refire_rulings(None, &decisions).unwrap();
        let items = spec_ruling_items(&refire.body.unwrap());
        assert_eq!(items.len(), 2);
        assert!(items[0]
            .text
            .trim()
            .ends_with("30. Preserve original pins."));
        assert!(items[1]
            .text
            .trim()
            .ends_with("31. Record the evidence timestamp."));
        assert_eq!(refire.counts.items, 2);
        assert!(
            reply.contains("Chair rulings recorded from this answer: 2."),
            "{reply}"
        );
    }

    #[tokio::test]
    async fn owner_loop_short_park_label_alone_records_no_ruling() {
        let rt = runtime();
        let source = "ct_short_park_label_only";
        let answer = "PARK for chair rulings!";
        let ask_id = seed_prefixed_owner_answer(&rt, source, answer, now_ms());
        let reply = owner_loop_answer_outcome(&rt.store, &ask_id, answer).unwrap();
        let snapshot = rt.store.get_consult_snapshot(source).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let decision = rt
            .store
            .latest_spec_decision(source, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        let payload: Value = serde_json::from_str(&decision.payload_text).unwrap();
        assert_eq!(payload["decision"], "park");
        let campaign = rt.store.get_campaign(source).unwrap().unwrap();
        assert!(rt
            .campaign
            .spec_refire_owner_answers(rt.campaign_ports(), &campaign)
            .unwrap()
            .is_empty());
        assert!(reply.contains("no text beyond the option"), "{reply}");
    }

    #[test]
    fn owner_loop_numbered_ruling_list_does_not_promote_body_lists() {
        let first = "30. Preserve original pins.\n   1. Check the original route.";
        let last = "31. Keep the evidence timestamp.\n\nThen confirm.\n\n1. Run the confirmation.";
        let ruling_text = format!("{first}\n{last}");
        assert_eq!(recorded_chair_ruling_count(&ruling_text), 2);
        assert_eq!(
            numbered_owner_ruling_chunks(&ruling_text),
            [
                ("ruling-30".to_string(), first.to_string()),
                ("ruling-31".to_string(), last.to_string()),
            ]
        );
        let ordinary =
            format!("These are implementation steps, not ruling labels.\n\n{ruling_text}");
        assert_eq!(recorded_chair_ruling_count(&ordinary), 1);
        assert_eq!(
            numbered_owner_ruling_chunks(&ordinary),
            [("owner-ruling".to_string(), ordinary)]
        );
    }

    #[tokio::test]
    async fn park_for_chair_rulings_with_text_records_rulings_and_acknowledges_them() {
        let rt = runtime();
        let id = "ct_keep_parked_ruling";
        let ruling = "Preserve existing fingerprints and exclude Intel.";
        let answer = format!("park for chair rulings\n\n{ruling}");
        let ask_id = seed_prefixed_owner_answer(&rt, id, &answer, now_ms());
        let reply = owner_loop_answer_outcome(&rt.store, &ask_id, &answer).unwrap();
        assert!(
            reply.contains("Chair rulings recorded from this answer: 1."),
            "{reply}"
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let decisions = rt.store.list_spec_decisions(id).unwrap();
        let supplied = decisions
            .iter()
            .filter(|d| d.kind == SpecDecisionKind::SuppliedRuling)
            .collect::<Vec<_>>();
        assert_eq!(supplied.len(), 1, "{decisions:?}");
        assert!(supplied[0].payload_text.contains(ruling), "{supplied:?}");
        assert!(
            !supplied[0].payload_text.contains("keep parked"),
            "{supplied:?}"
        );
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        assert_eq!(
            campaign.holding_reason,
            Some(SpecHoldingReason::EscalationParked)
        );
        assert!(campaign_normative_rulings(&campaign, &decisions)
            .unwrap()
            .iter()
            .any(|r| r.answer == ruling));
    }

    #[tokio::test]
    async fn every_owner_loop_option_preserves_extra_text_as_a_ruling() {
        let rt = runtime();
        for (index, (label, fold_budget)) in [
            ("1", false),
            ("continue 2 more rounds", false),
            ("fold and mint as-is", false),
            ("park for chair rulings", false),
            ("mint over ceiling", true),
            ("split the campaign", true),
            ("refire with consolidating rulings", true),
        ]
        .into_iter()
        .enumerate()
        {
            let id = format!("ct_option_ruling_{index}");
            let ruling = "Preserve existing fingerprints.";
            let answer = format!("{label}\n\n{ruling}");
            let mut ask_id = seed_prefixed_owner_answer(&rt, &id, &answer, now_ms());
            if fold_budget {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE ask_requests SET context='Spec fold budget' WHERE request_id=?1",
                        rusqlite::params![ask_id],
                    )
                    .unwrap();
            }
            if matches!(label, "fold and mint as-is" | "mint over ceiling") {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                    "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,'{}',1,?3)",
                    rusqlite::params![id, format!("synthesis-{id}"), now_ms()],
                ).unwrap();
                let mint_ask_id = format!("owner-loop-{id}-mint-r5");
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE ask_requests SET request_id=?2 WHERE request_id=?1",
                        rusqlite::params![ask_id, mint_ask_id],
                    )
                    .unwrap();
                ask_id = mint_ask_id;
            }
            let reply = owner_loop_answer_outcome(&rt.store, &ask_id, &answer).unwrap();
            assert!(reply.contains("recorded"), "{label}: {reply}");
            let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            rt.campaign
                .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
                .await
                .unwrap();
            let decisions = rt.store.list_spec_decisions(&id).unwrap();
            assert_eq!(
                decisions
                    .iter()
                    .filter(
                        |d| d.kind == SpecDecisionKind::SuppliedRuling && d.payload_text == ruling
                    )
                    .count(),
                1,
                "{label}: {decisions:?}"
            );
        }
    }

    // A fold-and-mint answer records which blocking-finding clusters it leaves
    // unresolved. When the round history cannot be read, or the round's findings do
    // not decode, the answer is refused and no decision is written; it used to be
    // recorded durably with an empty unresolved list.
    #[tokio::test]
    async fn fold_and_mint_answer_refuses_unreadable_round_findings_instead_of_recording_none() {
        let rt = runtime();
        for (index, fault) in ["findings_unreadable", "round_history_unreadable"]
            .into_iter()
            .enumerate()
        {
            let id = format!("ct_fold_unresolved_{index}");
            let answer = "fold and mint as-is";
            let ask_id = seed_prefixed_owner_answer(&rt, &id, answer, now_ms());
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,'{}',1,?3)",
                rusqlite::params![id, format!("synthesis-{id}"), now_ms()],
            ).unwrap();
            let mint_ask_id = format!("owner-loop-{id}-mint-r5");
            conn.execute(
                "UPDATE ask_requests SET request_id=?2 WHERE request_id=?1",
                rusqlite::params![ask_id, mint_ask_id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,5,'{}','{\"not\":\"a findings list\"}','{}','{}','{}',?2)",
                rusqlite::params![id, now_ms()],
            ).unwrap();
            if fault == "round_history_unreadable" {
                conn.execute(
                    "UPDATE spec_round SET findings_json='[]' WHERE campaign_id=?1",
                    [&id],
                )
                .unwrap();
                conn.execute_batch("ALTER TABLE spec_round RENAME TO spec_round_hidden")
                    .unwrap();
            }
            drop(conn);
            let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
            let error = rt
                .campaign
                .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
                .await
                .unwrap_err();
            if fault == "round_history_unreadable" {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute_batch("ALTER TABLE spec_round_hidden RENAME TO spec_round")
                    .unwrap();
                assert_eq!(error.code, "store_error", "{fault}: {error:?}");
                assert!(
                    error.message.contains("no such table: spec_round"),
                    "{fault}: {}",
                    error.message
                );
            } else {
                assert_eq!(error.code, "corrupt_data", "{fault}: {error:?}");
                assert!(
                    error
                        .message
                        .contains("spec findings for owner-loop round 5"),
                    "{fault}: {}",
                    error.message
                );
            }
            let decisions = rt.store.list_spec_decisions(&id).unwrap();
            assert!(
                decisions
                    .iter()
                    .all(|decision| decision.kind != SpecDecisionKind::OwnerAnswer),
                "{fault}: no owner decision may be recorded: {decisions:?}"
            );
        }
    }

    const UNREADABLE_SPEC_DOCUMENT_JSON: &str =
        r#"{"schema":1,"sections":{"base":"base bytes"},"append_only_files":"src/a.rs"}"#;

    // A continue answer whose extra text becomes an owner ruling is told which fold
    // sections the ruling reopens. With an unreadable document that cannot be known:
    // the reply says the document is unreadable instead of "it names no existing
    // section", and the campaign refuses to record the ruling's section citations.
    #[tokio::test]
    async fn owner_ruling_on_an_unreadable_document_is_named_in_the_reply_and_refused() {
        let rt = runtime();
        let id = "ct_owner_ruling_unreadable_document";
        let answer = "1\n\nPreserve the base section's fingerprints.";
        let ask_id = seed_prefixed_owner_answer(&rt, id, answer, now_ms());
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
                rusqlite::params![id, UNREADABLE_SPEC_DOCUMENT_JSON],
            )
            .unwrap();
        let reply = owner_loop_answer_outcome(&rt.store, &ask_id, answer).unwrap();
        assert!(
            reply.contains(crate::athena_render::SPEC_DOCUMENT_UNREADABLE_LINE),
            "{reply}"
        );
        assert!(!reply.contains("names no existing section"), "{reply}");
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let error = rt
            .campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap_err();
        assert_eq!(error.code, "corrupt_data", "{error:?}");
        assert!(
            error.message.starts_with("spec document: "),
            "{}",
            error.message
        );
        let decisions = rt.store.list_spec_decisions(id).unwrap();
        assert!(
            decisions
                .iter()
                .all(|decision| decision.kind != SpecDecisionKind::OwnerAnswer),
            "{decisions:?}"
        );
    }

    // Failure and review reports attribute findings to the document's sections. With an
    // unreadable document they say so in front of the findings rather than reading
    // as a document with no sections.
    #[test]
    fn spec_reports_name_an_unreadable_document_in_front_of_the_findings() {
        let rt = runtime();
        let id = "ct_reports_unreadable_document";
        create_test_campaign(&rt, id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,0,'{}',?2,'{}','{}','{}',?3)",
            rusqlite::params![id, json!([{"category": "coherence", "detail": "The base section contradicts itself.", "blocking": true, "section": "base"}]).to_string(), now_ms()],
        ).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![id, UNREADABLE_SPEC_DOCUMENT_JSON],
        )
        .unwrap();
        drop(conn);
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let rounds = rt.store.list_spec_rounds(id).unwrap();
        let line = crate::athena_render::SPEC_DOCUMENT_UNREADABLE_LINE;
        let report = render_spec_failure_report(
            &consult,
            &campaign,
            &rounds,
            "spec_round_cap_reached",
            None,
            None,
            None,
        );
        assert!(
            report.contains(&format!(
                "## Finding-count trajectory\n\n{line} spec document: "
            )),
            "{report}"
        );
        assert!(
            report.contains(&format!("## Last round findings\n\n{line} spec document: ")),
            "{report}"
        );
        let path = write_spec_mint_review_output(
            &prefrontal_campaign::consult::runtime::consult_output_directory(
                &consult.caller_directory,
                &consult.consult_id,
            ),
            &consult,
            &campaign,
            &rounds,
            &[],
        )
        .unwrap();
        let review = std::fs::read_to_string(path).unwrap();
        assert!(
            review.contains(&format!("## Open findings\n\n{line} spec document: ")),
            "{review}"
        );
    }

    #[tokio::test]
    async fn caller_park_answer_reply_counts_four_and_refire_queues_no_park_notice() {
        let rt = runtime();
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let id = "ct_caller_park_ack";
        let ask_id = seed_prefixed_owner_answer(&rt, id, LIVE_SHAPED_PARK_ANSWER, now_ms());
        let reply = owner_loop_answer_outcome(&rt.store, &ask_id, LIVE_SHAPED_PARK_ANSWER).unwrap();
        assert!(
            reply.contains("Chair rulings recorded from this answer: 4."),
            "{reply}"
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();

        let document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                ("intent".into(), "Apply the chair rulings.".into()),
                ("constraints".into(), "Keep provenance.".into()),
                (
                    "acceptance_sketch".into(),
                    "The folded draft validates.".into(),
                ),
                ("non_goals".into(), "No unrelated edits.".into()),
                ("open_questions".into(), "None.".into()),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3 WHERE campaign_id=?1",
            rusqlite::params![
                id,
                serde_json::to_string(&document).unwrap(),
                rt.core_ctx
                    .project_root
                    .join("caller-park.md")
                    .to_string_lossy()
            ],
        )
        .unwrap();
        drop(conn);
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                json!({
                    "prompt": "", "callerKind": "primary", "callerProviderId": "provider",
                    "callerDirectory": rt.core_ctx.project_root,

                    "availableModels": ["mock/model"], "refire": id, "roundsCap": 2
                }),
            )
            .await
            .unwrap();
        assert!(receipt["consultId"].as_str().is_some(), "{receipt}");
        assert_eq!(receipt["recordedChairRulingItems"], json!(4), "{receipt}");
        assert!(
            crate::inbox::family_a::notice_lookup_for_tests(
                rt.store.as_ref(),
                &format!("notify-owner-loop-park-consumed-{id}-r5")
            )
            .unwrap()
            .is_none(),
            "caller reply must not enqueue a park notice that can land after refire"
        );
    }

    async fn assert_park_answer_refire_imports_rulings_once(mint_only: bool, restate: bool) {
        let rt = runtime();
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let source = "ct_pending_park_rulings";
        let replacement = |id: &str, section: &str, text: &str| {
            format!(
                "{id}. Replace {section} verbatim.\n```replace-section\n{}\n```",
                json!({"section": section, "text": text}),
            )
        };
        let answer = format!(
            "park for chair rulings\n\n{}\n\n{}",
            replacement("R2", "constraints", "Chair constraints."),
            replacement("R10", "non_goals", "Chair non-goals.")
        );
        let ask_id = seed_prefixed_owner_answer(&rt, source, &answer, now_ms());
        assert!(owner_loop_answer_outcome(&rt.store, &ask_id, &answer)
            .unwrap()
            .contains("Chair rulings recorded from this answer: 2."));
        seed_frozen_spec_aggregator(&rt, source);
        let draft = rt.core_ctx.project_root.join("pending-park.md");
        std::fs::write(
            &draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let validated = validate_spec_draft_snapshot_for_fire(
            draft.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1' WHERE campaign_id=?1",
            rusqlite::params![source, serde_json::to_string(&document).unwrap(), draft.to_string_lossy()],
        ).unwrap();
        conn.execute(
            "INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)",
            rusqlite::params![source, json!({"schema": 1, "route": "spec", "class": "SPEC", "evidence_mode": "shared", "execution_mode": "vocabulary-restricted", "panel_spec": {"size": 1, "iq_floor": 0, "diversity": "family", "class": "SPEC"}, "gather": false}).to_string(), format!("{source}-classify"), now_ms()],
        ).unwrap();
        drop(conn);

        // Refire immediately after the tool's acknowledgement, before a recovery tick consumes the answer.
        let ruling_file = rt.core_ctx.project_root.join("next-ruling.md");
        let non_goals = if restate {
            "Refire non-goals."
        } else {
            "Chair non-goals."
        };
        let mut prompt = String::new();
        if restate {
            prompt.push_str(&replacement("R10", "non_goals", non_goals));
            prompt.push_str("\n\n");
        }
        prompt.push_str(&replacement(
            "R11",
            "acceptance_sketch",
            "Chair acceptance.",
        ));
        std::fs::write(&ruling_file, prompt).unwrap();
        let mut params = refire_fixture_params(&rt, source, mint_only);
        params["rulings"] = json!(ruling_file);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        if mint_only {
            assert!(rt
                .campaign
                .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        } else {
            // Seat the real successor at round 0 without running an external gatherer or panel.
            rt.campaign
                .inherit_refire_owner_decision(rt.campaign_ports(), &snapshot, false)
                .unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE consult SET phase='fanout',round=0 WHERE consult_id=?1",
                [id],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase='fanout',round_cursor=0 WHERE campaign_id=?1",
                [id],
            )
            .unwrap();
        }
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        if mint_only {
            assert!(matches!(
                rt.campaign
                    .drive_spec_mint_only_ruling_application(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                MintOnlyRulingPass::Holding
            ));
        } else {
            assert!(rt
                .campaign
                .drive_spec_ruling_application(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        }
        assert_eq!(
            rt.store
                .get_spec_ruling_application(id)
                .unwrap()
                .unwrap()
                .outcome,
            "applied"
        );
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let ruled = stored_spec_document(&campaign).unwrap();
        assert_eq!(ruled.sections["constraints"], "Chair constraints.");
        assert_eq!(ruled.sections["non_goals"], non_goals);
        assert_eq!(ruled.sections["acceptance_sketch"], "Chair acceptance.");
        assert!(AskStore::get(rt.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        let report =
            std::fs::read_to_string(receipt["rulingApplicationReportPath"].as_str().unwrap())
                .unwrap();
        let dispositions = report
            .split("## Ruling dispositions")
            .nth(1)
            .unwrap()
            .split("## Ruling-application fold")
            .next()
            .unwrap();
        let rows = dispositions
            .lines()
            .filter(|line| line.starts_with("| R") || line.starts_with("| owner-ruling-"))
            .skip(1)
            .map(|line| line.split('|').nth(1).unwrap().trim())
            .collect::<Vec<_>>();
        assert_eq!(
            rows.iter()
                .map(|id| id.rsplit('-').next().unwrap())
                .collect::<Vec<_>>(),
            ["R2", "R10", "R11"],
            "{report}"
        );

        // The applied fold is the next source; historical replacements must not run again.
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .cancel_spec_and_publish_failure(
                rt.campaign_ports(),
                &snapshot,
                campaign.phase,
                "spec_panel_exhausted",
            )
            .await
            .unwrap();
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, id, false),
            )
            .await
            .unwrap();
        let next = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, next).await;
        let campaign = rt.store.get_campaign(next).unwrap().unwrap();
        let next_document = stored_spec_document(&campaign).unwrap();
        let plan = rt
            .campaign
            .spec_refire_application_plan(rt.campaign_ports(), &campaign, &next_document)
            .unwrap();
        assert!(
            plan.replacements.is_empty(),
            "previous rulings: {:?}\nnext rulings: {:?}",
            spec_ruling_application_rulings(&ruled),
            spec_ruling_application_rulings(&next_document)
        );
        assert!(plan.ordinary_ids.is_empty());
        for id in rows {
            assert_eq!(plan.dispositions[id], "unchanged");
        }
    }

    #[tokio::test]
    async fn park_answer_refire_imports_rulings_once_in_owner_order() {
        assert_park_answer_refire_imports_rulings_once(false, false).await;
    }

    #[tokio::test]
    async fn park_answer_rounds_zero_refire_imports_rulings_once() {
        assert_park_answer_refire_imports_rulings_once(true, false).await;
    }

    #[tokio::test]
    async fn park_answer_refire_prompt_overrides_without_reordering_or_duplicates() {
        assert_park_answer_refire_imports_rulings_once(false, true).await;
    }

    const UNNUMBERED_REFIRE_PROMPT: &str = "R14 to R18 in the parked answer are normative and settle every open finding of round 1 and its slice fences.";

    async fn assert_park_answer_refire_preserves_ruling_identity(explicit: bool) {
        let rt = runtime();
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let source = "ct_parked_ruling_identity";
        let recorded = (14..=18)
            .map(|id| format!("#### R{id}.\n\nKeep ruling {id}'s original text."))
            .collect::<Vec<_>>();
        let answer = format!("park for chair rulings\n\n{}", recorded.join("\n\n"));
        let ask_id = seed_prefixed_owner_answer(&rt, source, &answer, now_ms());
        assert!(owner_loop_answer_outcome(&rt.store, &ask_id, &answer)
            .unwrap()
            .contains("Chair rulings recorded from this answer: 5."));
        let draft = rt.core_ctx.project_root.join("parked-ruling-identity.md");
        let validated = validate_spec_draft_snapshot_for_fire(
            draft.clone(),
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft()
                .as_bytes()
                .to_vec(),
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3 WHERE campaign_id=?1",
            rusqlite::params![
                source,
                serde_json::to_string(&document).unwrap(),
                draft.to_string_lossy()
            ],
        )
        .unwrap();
        drop(conn);
        let prompt = if explicit {
            "#### R14.\n\nReplace the original ruling deliberately."
        } else {
            UNNUMBERED_REFIRE_PROMPT
        };
        let ruling_file = rt.core_ctx.project_root.join("refire-ruling-identity.md");
        std::fs::write(&ruling_file, prompt).unwrap();
        let mut params = refire_fixture_params(&rt, source, false);
        params["rulings"] = json!(ruling_file);

        // Refire consumes the parked answer before projecting the successor's
        // draft, even when recovery has not yet recorded the answer's rulings.
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        assert!(AskStore::get(rt.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        let successor = receipt["consultId"].as_str().unwrap();
        let snapshot = rt
            .store
            .get_spec_draft_snapshot(successor)
            .unwrap()
            .unwrap();
        let validated = validate_spec_draft_snapshot_for_fire(
            snapshot.draft_path.into(),
            snapshot.draft_bytes,
            None,
            true,
        )
        .unwrap();
        let document = spec_document_from_draft(&validated);
        let projected = spec_ruling_application_rulings(&document).unwrap();
        let items = spec_ruling_items(projected);
        let mut answer_ids = Vec::new();
        for (index, original) in recorded.iter().enumerate() {
            let id = format!("R{}", index + 14);
            let matches = items
                .iter()
                .filter(|item| item.id.ends_with(&format!("-{id}")))
                .collect::<Vec<_>>();
            assert_eq!(matches.len(), 1, "{projected}");
            let (title, body) = original.split_once('\n').unwrap();
            assert!(
                matches[0]
                    .text
                    .lines()
                    .next()
                    .unwrap()
                    .ends_with(title.trim_start_matches('#').trim_start()),
                "{projected}"
            );
            assert!(
                matches[0].text.trim_end().ends_with(body.trim_end()),
                "{projected}"
            );
            answer_ids.push(matches[0].id.clone());
        }
        let decisions = rt.store.list_spec_decisions(source).unwrap();
        assert!(decisions
            .iter()
            .any(|decision| decision.kind == SpecDecisionKind::SuppliedRuling
                && decision.payload_text == prompt));
        if explicit {
            assert_eq!(items.len(), 6, "{projected}");
            assert_eq!(
                items
                    .iter()
                    .find(|item| item.id == "R14")
                    .unwrap()
                    .text
                    .trim(),
                prompt
            );
            assert!(receipt.get("rulingRepeats").is_none(), "{receipt}");
            assert!(receipt.get("rulingRecordings").is_none(), "{receipt}");
        } else {
            assert_eq!(items.len(), 6, "{projected}");
            let guidance = items
                .iter()
                .find(|item| item.id == SPEC_UNLABELLED_GUIDANCE_ID)
                .unwrap();
            assert_eq!(guidance.text.trim(), prompt);
            assert!(receipt.get("rulingRepeats").is_none(), "{receipt}");
            assert_eq!(receipt["rulingRecordings"], "Unnumbered ruling prose was recorded as owner guidance (owner-guidance). Section-edit fences apply as written and are not part of it.");
            answer_ids.push(SPEC_UNLABELLED_GUIDANCE_ID.to_string());
            assert_eq!(
                spec_ruling_plan(&document).unwrap().ordinary_ids,
                answer_ids
            );
        }
    }

    #[tokio::test]
    async fn park_answer_unnumbered_refire_preserves_recorded_rulings() {
        assert_park_answer_refire_preserves_ruling_identity(false).await;
    }

    #[tokio::test]
    async fn park_answer_and_refire_file_can_use_the_same_ruling_label() {
        assert_park_answer_refire_preserves_ruling_identity(true).await;
    }

    #[test]
    fn refire_projection_keeps_separate_owner_guidance_out_of_numbered_rulings() {
        let decisions = [
            owner_answer_decision(0, "Keep the first guidance."),
            owner_answer_decision(1, "R14. Keep the numbered ruling."),
            owner_answer_decision(2, UNNUMBERED_REFIRE_PROMPT),
        ];
        let body = spec_refire_rulings(None, &decisions).unwrap().body.unwrap();
        let items = spec_ruling_items(&body);
        assert_eq!(items.len(), 2, "{body}");
        assert!(items
            .iter()
            .find(|item| item.id.ends_with("-R14"))
            .unwrap()
            .text
            .trim()
            .ends_with("R14. Keep the numbered ruling."));
        assert_eq!(
            items
                .iter()
                .find(|item| item.id == SPEC_UNLABELLED_GUIDANCE_ID)
                .unwrap()
                .text
                .trim(),
            format!("Keep the first guidance.\n\n{UNNUMBERED_REFIRE_PROMPT}")
        );
    }

    #[tokio::test]
    async fn exact_park_option_records_no_ruling_and_real_refire_applies() {
        use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::{
            acknowledge_send, drive_ruling_pass_fanout, round_zero_member_attempts,
            ruling_pass_attempts, seed_ruling_pass_refire_with, RULING_PASS_CONTRADICTED_DESIGN,
            RULING_PASS_RULED_DESIGN,
        };
        let rt = runtime();
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let id = "ct_exact_park_option";
        let option = owner_loop_ask_options(OwnerLoopAskKind::Convergence, id, 2)
            .into_iter()
            .find(|o| o.answer == OwnerLoopAnswer::Park)
            .unwrap()
            .label;
        let ask_id = seed_prefixed_owner_answer(&rt, id, &option, now_ms());
        let outcome = owner_loop_answer_outcome(&rt.store, &ask_id, &option).unwrap();
        assert!(outcome.contains("no owner ruling is recorded"), "{outcome}");
        assert!(
            outcome.contains("Chair rulings recorded from this answer: 0."),
            "{outcome}"
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );
        assert!(rt
            .store
            .list_spec_decisions(id)
            .unwrap()
            .iter()
            .all(|d| d.kind != SpecDecisionKind::SuppliedRuling));
        let source = rt.store.get_campaign(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .spec_refire_owner_answers(rt.campaign_ports(), &source)
            .unwrap()
            .is_empty());

        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();

        let document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                ("intent".into(), "Require independent grants.".into()),
                ("design".into(), RULING_PASS_CONTRADICTED_DESIGN.into()),
                ("constraints".into(), "Keep provenance.".into()),
                ("acceptance_sketch".into(), "The fold validates.".into()),
                ("non_goals".into(), "No unrelated edits.".into()),
                ("open_questions".into(), "None.".into()),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2,spec_draft_path=?3 WHERE campaign_id=?1",
            rusqlite::params![
                id,
                serde_json::to_string(&document).unwrap(),
                rt.core_ctx
                    .project_root
                    .join("exact-park.md")
                    .to_string_lossy()
            ],
        )
        .unwrap();
        drop(conn);
        let ruling_file = rt.core_ctx.project_root.join("real-ruling.md");
        std::fs::write(
            &ruling_file,
            "C1. The `design` must require independent read grants.",
        )
        .unwrap();
        let receipt = rt.campaign.athena_consult_op(rt.owned_campaign_ports(), json!({
            "prompt": "", "callerKind": "primary", "callerProviderId": "provider", "callerDirectory": rt.core_ctx.project_root,
             "availableModels": ["mock/model"],
            "refire": id, "rulings": ruling_file,
        })).await.unwrap();
        assert_eq!(receipt["recordedChairRulingItems"], 1);
        let successor = receipt["consultId"].as_str().unwrap();
        let draft = rt
            .store
            .get_spec_draft_snapshot(successor)
            .unwrap()
            .expect("refire must freeze its successor draft");
        let assembled = String::from_utf8(draft.draft_bytes.clone()).unwrap();
        assert!(!assembled.contains("Resumption is owner-fired"));
        assert!(!assembled.contains("parks until YOU fire"));
        let parsed = validate_spec_draft_snapshot_for_fire(
            PathBuf::from(draft.draft_path),
            draft.draft_bytes,
            None,
            true,
        )
        .unwrap();
        let admitted = spec_document_from_draft(&parsed);
        // The test helper adds the refire introduction. Pass only the ledger
        // below it so a second copy of the introduction is not parsed as a ruling.
        let rulings = spec_ruling_application_rulings(&admitted)
            .expect("the explicit ruling must appear in the refire draft");
        let ledger_body = rulings.strip_prefix("The following chair rulings are normative and override conflicting earlier text.\n\n").expect("refire draft includes its generated introduction");
        assert_eq!(
            spec_ruling_items(rulings)
                .into_iter()
                .map(|item| item.id)
                .collect::<Vec<_>>(),
            ["C1"]
        );
        let pass_id = "ct_exact_park_application";
        seed_ruling_pass_refire_with(
            &rt,
            pass_id,
            now_ms(),
            RULING_PASS_CONTRADICTED_DESIGN,
            ledger_body,
        );
        drive_ruling_pass_fanout(&rt, pass_id).await;
        let attempt = ruling_pass_attempts(&rt, pass_id)
            .pop()
            .expect("the ruling pass must send before round zero");
        let sent = acknowledge_send(&rt, &attempt, now_ms());
        rt.campaign
            .emit_spec_section_for_tool_call(
                rt.campaign_ports(),
                &sent.session_id,
                Some("design"),
                "design",
                RULING_PASS_RULED_DESIGN,
            )
            .unwrap();
        let reply = json!({"schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1, "revised_sections": ["design"],
            "ruling_dispositions": {"C1": "applied: design requires independent read grants."}, "summary": "Applied C1."}).to_string();
        assert!(rt.campaign.harvest_spec_ruling_application(
            rt.campaign_ports(),
            &sent,
            &project_report_folder(&rt),
            Some(&reply),
            now_ms()
        ));
        drive_ruling_pass_fanout(&rt, pass_id).await;
        let application = rt
            .store
            .get_spec_ruling_application(pass_id)
            .unwrap()
            .unwrap_or_else(|| {
                panic!(
                    "the harvested pass must be recorded: {:?}",
                    ruling_pass_attempts(&rt, pass_id)
                )
            });
        assert_eq!(application.outcome, "applied");
        assert_eq!(round_zero_member_attempts(&rt, pass_id).len(), 1);
        let ledger = rt
            .campaign
            .spec_refire_owner_answers(
                rt.campaign_ports(),
                &rt.store.get_campaign(id).unwrap().unwrap(),
            )
            .unwrap();
        assert_eq!(ledger.len(), 1);
        assert!(ledger
            .iter()
            .all(|d| !d.payload_text.contains("Resumption is owner-fired")
                && !d.payload_text.contains("parks until YOU fire")));
    }

    #[test]
    fn exact_offered_options_have_no_ruling_text() {
        for kind in [OwnerLoopAskKind::Convergence, OwnerLoopAskKind::FoldBudget] {
            for option in owner_loop_ask_options(kind, "ct_option", 2) {
                assert_eq!(
                    owner_loop_answer_guidance(
                        &option.label,
                        &owner_loop_ask_options(kind, "ct_option", 2)
                    ),
                    None
                );
                let answer = format!("{}\n\nC1. Change the constraints.", option.label);
                assert_eq!(
                    owner_loop_answer_guidance(
                        &answer,
                        &owner_loop_ask_options(kind, "ct_option", 2)
                    )
                    .as_deref(),
                    Some("C1. Change the constraints.")
                );
            }
        }
    }

    #[tokio::test]
    async fn operator_park_answer_without_refire_notice_counts_four() {
        let rt = runtime();
        let id = "ct_operator_park_ack";
        let ask_id = seed_prefixed_owner_answer(&rt, id, LIVE_SHAPED_PARK_ANSWER, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE ask_requests SET answered_by=NULL WHERE request_id=?1",
            [ask_id],
        )
        .unwrap();
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let intent = crate::inbox::family_a::notice_lookup_for_tests(
            rt.store.as_ref(),
            &format!("notify-owner-loop-park-consumed-{id}-r5"),
        )
        .unwrap()
        .expect("operator answer needs a queued acknowledgement");
        assert!(
            intent
                .payload_json
                .contains("Chair rulings recorded from this answer: 4."),
            "{}",
            intent.payload_json
        );
        let source = rt.store.get_campaign(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .spec_recorded_chair_ruling_counts(rt.campaign_ports(), &source)
                .unwrap()
                .items,
            4
        );
    }

    #[tokio::test]
    async fn foreign_owner_answer_drive_stamps_ask_and_decision_atomically_mutation_proof() {
        let runtime = runtime();
        let campaign_id = "ct_foreign_owner_answer_drive";
        let now = now_ms();
        let ask_id =
            seed_prefixed_owner_answer(&runtime, campaign_id, PREFIXED_CONTINUE_ANSWER, now);

        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Resume
        );

        let ask = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap();
        assert_eq!(ask.answer.as_deref(), Some(PREFIXED_CONTINUE_ANSWER));
        assert!(ask.answered_at.is_some());
        assert!(ask.consumed_at.is_some());
        let owner_answer = runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .expect("owner answer decision");
        assert_eq!(owner_answer.verdict, Some(SpecDecisionVerdict::Continue));
        let campaign = runtime.store.get_campaign(campaign_id).unwrap().unwrap();
        assert_eq!(campaign.holding_reason, None);
        assert_eq!(campaign.phase, CampaignPhase::Fanout);

        let parked_id = "ct_prefixed_park_answer_drive";
        let parked_ask_id =
            seed_prefixed_owner_answer(&runtime, parked_id, PREFIXED_PARK_WITH_RULINGS, now + 1);
        let parked_snapshot = runtime
            .store
            .get_consult_snapshot(parked_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &parked_snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );
        let parked_ask = AskStore::get(runtime.store.as_ref(), &parked_ask_id)
            .unwrap()
            .unwrap();
        assert!(parked_ask.consumed_at.is_some());
        let parked_decision = runtime
            .store
            .latest_spec_decision(parked_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .expect("park owner answer decision");
        assert_eq!(parked_decision.verdict, Some(SpecDecisionVerdict::Escalate));
        let rulings = spec_refire_rulings(None, std::slice::from_ref(&parked_decision))
            .unwrap()
            .body
            .expect("park answer rulings");
        assert!(rulings.contains("Rulings follow"));
        let parked_campaign = runtime.store.get_campaign(parked_id).unwrap().unwrap();
        assert_eq!(
            parked_campaign.holding_reason,
            Some(SpecHoldingReason::EscalationParked)
        );
        let detail = runtime
            .campaign
            .consult
            .get_query(runtime.as_ref(), json!({"consultId": parked_id}))
            .unwrap();
        assert_eq!(detail["currentPhase"]["phase"], "escalation_parked");
    }

    /// A refire carries its source's owner decision under the source's round index,
    /// which can exceed every round the refire itself runs. When the owner later
    /// parks the refire for chair rulings, that park is the campaign's newest owner
    /// answer: refire admission must read it (not the copied decision) and accept
    /// the campaign, and the campaign detail must show the parked phase admission reads.
    #[tokio::test]
    async fn owner_park_on_a_refire_admits_refire_and_the_view_shows_the_phase_admission_reads() {
        let runtime = runtime();
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &runtime.core_ctx.project_root,
        );
        let campaign_id = "ct_refire_parked_for_rulings";
        let source_id = "ct_refire_parked_for_rulings_source";
        let now = now_ms();
        seed_prefixed_owner_answer(&runtime, campaign_id, "park for chair rulings", now);
        create_test_campaign(&runtime, source_id, now - 20_000);
        let document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                (
                    "intent".to_string(),
                    "Park a refire for chair rulings.".to_string(),
                ),
                (
                    "constraints".to_string(),
                    "Admission reads the park.".to_string(),
                ),
                (
                    "acceptance_sketch".to_string(),
                    "Refire is admitted.".to_string(),
                ),
                ("non_goals".to_string(), "No new state.".to_string()),
                ("open_questions".to_string(), "- None.".to_string()),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE campaign SET refired_from=?2,spec_draft_path=?3,spec_document_json=?4
                 WHERE campaign_id=?1",
                rusqlite::params![
                    campaign_id,
                    source_id,
                    runtime
                        .core_ctx
                        .project_root
                        .join("parked-refire.md")
                        .to_string_lossy(),
                    serde_json::to_string(&document).unwrap(),
                ],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET phase='failed',terminal_outcome='superseded_for_test',
                   spec_draft_path=?2
                 WHERE campaign_id=?1",
                rusqlite::params![
                    source_id,
                    runtime
                        .core_ctx
                        .project_root
                        .join("parked-refire-root.md")
                        .to_string_lossy(),
                ],
            )
            .unwrap();
        // The source decision this refire copied when it fired: fold and mint,
        // recorded under the source's round 7, above the refire's parked round 5.
        runtime
            .store
            .insert_spec_decision(&InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: 7,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: Some(SpecDecisionVerdict::FoldAndMint),
                trigger: Some(format!("refire_from:{source_id}")),
                trajectory_json: "[]".to_string(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".to_string(),
                section_citations_json: "[]".to_string(),
                payload_text: json!({"decision": "fold_and_mint", "answer": "mint it"}).to_string(),
                actor: "campaign_owner".to_string(),
                created_at_ms: now - 10_000,
            })
            .unwrap();

        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting,
            "a park answer holds the campaign"
        );
        let campaign = runtime.store.get_campaign(campaign_id).unwrap().unwrap();
        assert!(
            campaign.is_escalation_parked(),
            "the park answer parks the campaign"
        );
        assert!(
            runtime
                .store
                .get_consult_snapshot(campaign_id)
                .unwrap()
                .unwrap()
                .attempts
                .is_empty(),
            "a parked campaign starts no next-round panel"
        );
        let detail = runtime
            .campaign
            .consult
            .get_query(runtime.as_ref(), json!({"consultId": campaign_id}))
            .unwrap();
        assert_eq!(
            detail["currentPhase"]["phase"],
            campaign.presented_phase_token()
        );
        assert_eq!(detail["currentPhase"]["phase"], "escalation_parked");
        let latest = runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(latest.verdict, Some(SpecDecisionVerdict::Escalate));

        // Refire admission reads consult columns keyed by project, so apply the
        // migrations that add those columns before firing the refire.

        drop(connection);
        let receipt = runtime
            .campaign
            .athena_consult_op(
                runtime.owned_campaign_ports(),
                json!({
                    "prompt": "",
                    "callerKind": "primary",
                    "callerProviderId": "provider",
                    "callerDirectory": runtime.core_ctx.project_root,

                    "availableModels": ["mock/model"],
                    "refire": campaign_id,
                }),
            )
            .await
            .expect("refire admission must accept a campaign the owner parked for chair rulings");
        assert!(
            receipt["consultId"].as_str().is_some(),
            "refire receipt: {receipt}"
        );
    }

    /// The owner answered the owner-loop ask with a park and said it would
    /// refire later. Then the ask's veto window passed and the drive recorded a
    /// coerced park on top. The campaign waits for the owner's refire, so work(show) and the
    /// consult list say so in the wait line, and the stall sweep sends nothing.
    const OWNER_PARK_WITH_REASON_ANSWER: &str = "park for chair rulings\n\nReason: the folded draft is solid, but none of its slices can begin yet. Slice 4 needs the final seed list, the 4a sketch and R10's bed layout plus a watering-limit ruling, and every later slice follows slice 4. I'll fire the spec with `rounds: 0` to mint as soon as those land, and import the watering-limit ruling then.";

    #[tokio::test]
    async fn owner_parked_campaign_names_the_refire_it_waits_for_and_gets_no_stall_notice() {
        const HOUR_MS: i64 = 3_600_000;
        let rt = runtime();
        let id = "ct_live_owner_park";
        let now = now_ms();
        let ask_id =
            seed_prefixed_owner_answer(&rt, id, OWNER_PARK_WITH_REASON_ANSWER, now - 50 * HOUR_MS);
        rt.store
            .register_inbox_test_head("head-aft", "opencode", "ses_aft_owner")
            .unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );
        // The veto window passes after the answer: the next drive records the
        // module's coerced park, which must not hide the owner's own answer.
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE ask_requests SET silence_policy_json='{\"mode\":\"veto_window\",\"waitUntil\":1,\"effectiveAutonomy\":0.0}'
             WHERE request_id=?1",
            [&ask_id],
        ).unwrap();
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET updated_at=?2 WHERE consult_id=?1",
            rusqlite::params![id, now - 48 * HOUR_MS],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET updated_at=?2 WHERE campaign_id=?1",
            rusqlite::params![id, now - 48 * HOUR_MS],
        )
        .unwrap();
        drop(conn);

        let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
        let answered_at = chrono::DateTime::from_timestamp_millis(
            ask.answered_at.expect("the drive stamps the answer"),
        )
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ");
        let expected = format!(
            "Parked by your answer to {ask_id} at {answered_at}: \"park for chair rulings Reason: the folded draft is solid, but none of its slices can begin yet. Slice 4 needs the final…\". It waits for you to refire it with work(action=\"spec\", id=\"{id}\")."
        );
        let shared_wait = rt.store.spec_owner_park_wait(id).unwrap().unwrap();
        assert_eq!(shared_wait.ask_id, ask_id);
        assert_eq!(shared_wait.answer, OWNER_PARK_WITH_REASON_ANSWER);

        let listed = rt
            .campaign
            .consult
            .list_query(rt.as_ref(), json!({}))
            .unwrap();
        let row = listed["consults"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["consultId"] == id)
            .unwrap()
            .clone();
        assert_eq!(row["waitsFor"], json!(expected));
        // The Athena list leaves spec campaigns out (`work show` inspects
        // them), so the park wait reaches the head through the app list row above.
        let glance = rt
            .campaign
            .consult_runtime_athena_list_glance(rt.campaign_ports(), &json!({}))
            .unwrap();
        assert!(
            glance["consults"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row["consultId"] != id),
            "{glance}"
        );

        assert_eq!(
            crate::campaign_waits::send_stall_notices(&rt.store, now),
            Ok(0)
        );
        let notice_id = crate::campaign_waits::stall_notice_id(
            id,
            rt.store.get_consult(id).unwrap().unwrap().phase_epoch,
        );
        assert!(crate::inbox::family_a::notice_for_tests(
            &rt.store,
            prefrontal_core_store::inbox::CAMPAIGN_NOTICE,
            "notice_id",
            &notice_id
        )
        .is_none());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let owned: i64 = conn
            .query_row(
                "SELECT count(*) FROM work_owner WHERE kind='consult' AND id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            owned, 1,
            "the campaign is an owned-execution scan candidate"
        );
        assert_eq!(rt.store.scan_owned_execution_stalls(now), Ok(0));
        let open: i64 = conn.query_row(
            "SELECT count(*) FROM owned_execution_stall WHERE kind='consult' AND execution_id=?1",
            [id], |row| row.get(0),
        ).unwrap();
        assert_eq!(
            open, 0,
            "the view's owner park also suppresses owned-execution alerts"
        );
    }

    /// A campaign whose phase has not moved for six hours tells its owner once,
    /// in the campaign notice family. One waiting on an open owner ask or on a
    /// routing reset time names its wait and is told nothing.
    #[tokio::test]
    async fn a_campaign_stalled_with_no_named_wait_tells_its_owner_once() {
        const HOUR_MS: i64 = 3_600_000;
        let rt = runtime();
        let now = now_ms();
        rt.store
            .register_inbox_test_head("head-aft", "opencode", "ses_aft_owner")
            .unwrap();
        let [stalled, asking, routing, recent] = [
            "ct_stalled_merge",
            "ct_stalled_open_ask",
            "ct_stalled_routing_reset",
            "ct_recent_merge",
        ];
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for (id, since) in [(stalled, 7), (asking, 7), (routing, 7), (recent, 5)] {
            create_test_campaign(&rt, id, now - 10 * HOUR_MS);
            conn.execute(
                "UPDATE consult SET consult_kind='spec',phase='merge',round=0,caller_session='ses_aft_owner',updated_at=?2
                 WHERE consult_id=?1",
                rusqlite::params![id, now - since * HOUR_MS],
            ).unwrap();
            conn.execute(
                "UPDATE campaign SET phase='merge',round_cursor=0 WHERE campaign_id=?1",
                [id],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO ask_requests
             (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
              owner_instance_id,question,blocking,asked_at)
             VALUES (?1,'parent_session',?2,?2,'ses_aft_owner','broca','Fold or continue?',1,?3)",
            rusqlite::params![format!("owner-loop-{asking}-r0"), asking, now - 7 * HOUR_MS],
        )
        .unwrap();
        conn.execute(
            "UPDATE consult SET routing_retry_at=?2 WHERE consult_id=?1",
            rusqlite::params![routing, now + HOUR_MS],
        )
        .unwrap();
        drop(conn);

        assert_eq!(
            crate::campaign_waits::send_stall_notices(&rt.store, now),
            Ok(1)
        );
        let notice = |id: &str| {
            let epoch = rt.store.get_consult(id).unwrap().unwrap().phase_epoch;
            crate::inbox::family_a::notice_for_tests(
                &rt.store,
                prefrontal_core_store::inbox::CAMPAIGN_NOTICE,
                "notice_id",
                &crate::campaign_waits::stall_notice_id(id, epoch),
            )
        };
        let (_, payload) = notice(stalled).expect("the stalled campaign's owner is told");
        let text = payload["parts"][0]["text"].as_str().unwrap();
        assert!(
            text.contains(&format!(
                "Campaign {stalled} has made no progress for 7 hours in phase merge, and nothing names what it waits for. Show it with work(action=\"show\", id=\"{stalled}\"), or cancel it if a later campaign replaced it."
            )),
            "{text}"
        );
        for id in [asking, routing, recent] {
            assert!(
                notice(id).is_none(),
                "{id} names its wait or is not stalled yet"
            );
        }
        // Once per stall: the next sweep sends nothing more.
        assert_eq!(
            crate::campaign_waits::send_stall_notices(&rt.store, now + 60_000),
            Ok(0)
        );
    }

    #[tokio::test]
    async fn stale_stall_candidate_does_not_notify_after_campaign_opens_an_ask() {
        use crate::campaign_waits::{stall_notice_id, stall_notice_text, STALL_AFTER_MS};

        let rt = runtime();
        let now = now_ms();
        let id = "ct_stall_races_owner_ask";
        let stalled_since = now - STALL_AFTER_MS - 3_600_000;
        rt.store
            .register_inbox_test_head("head-aft", "opencode", "ses_aft_owner")
            .unwrap();
        create_test_campaign(&rt, id, stalled_since);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='merge',round=0,caller_session='ses_aft_owner',updated_at=?2
             WHERE consult_id=?1",
            rusqlite::params![id, stalled_since],
        ).unwrap();
        conn.execute(
            "UPDATE campaign SET phase='merge',round_cursor=0 WHERE campaign_id=?1",
            [id],
        )
        .unwrap();
        let candidate = rt
            .store
            .stalled_consults(now, now - STALL_AFTER_MS, 10)
            .unwrap()
            .into_iter()
            .find(|row| row.consult_id == id)
            .expect("initially stalled");

        conn.execute(
            "INSERT INTO ask_requests
             (request_id,recipient_kind,asker_session_id,task_id,parent_session_id,
              owner_instance_id,question,blocking,asked_at)
             VALUES ('owner-loop-race-r0','parent_session',?1,?1,'ses_aft_owner','broca','Fold or continue?',1,?2)",
            rusqlite::params![id, now],
        ).unwrap();
        assert!(rt
            .store
            .stalled_consults(now, now - STALL_AFTER_MS, 10)
            .unwrap()
            .is_empty());

        let notice_id = stall_notice_id(id, candidate.phase_epoch);
        let payload =
            json!({"parts":[{"type":"text","text":stall_notice_text(id, 7, "merge")}]}).to_string();
        let rejected = |after: &str| {
            let outcome = rt
                .store
                .record_consult_stall_notice(&candidate, &notice_id, &payload, now)
                .unwrap();
            assert!(
                outcome.is_none(),
                "the stale snapshot cannot spend the epoch's notice after {after}: {outcome:?}"
            );
            let records: i64 = conn
                .query_row(
                    "SELECT count(*) FROM consult_stall_notice WHERE consult_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                records, 0,
                "declining to post after {after} must not consume the notice"
            );
        };
        rejected("an owner ask opens");

        conn.execute(
            "UPDATE ask_requests SET canceled_at=?1 WHERE request_id='owner-loop-race-r0'",
            [now],
        )
        .unwrap();
        conn.execute(
            "UPDATE consult SET routing_retry_at=?2 WHERE consult_id=?1",
            rusqlite::params![id, now + 60_000],
        )
        .unwrap();
        rejected("a routing wait starts");

        conn.execute("UPDATE consult SET routing_retry_at=NULL,phase_epoch=phase_epoch+1 WHERE consult_id=?1", [id]).unwrap();
        rejected("the phase epoch advances");
        assert_eq!(
            crate::campaign_waits::send_stall_notices(&rt.store, now),
            Ok(1),
            "the current epoch can still report a real stall"
        );
    }

    pub(crate) fn seed_frozen_spec_aggregator(rt: &ManagerRuntime, id: &str) {
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
              phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,registry_context_json)
             VALUES (?1,?2,'spec','merge',0,'spec-aggregator',1,1,'d',?1,?1,'replied',?3,?3,?3,?4)",
            rusqlite::params![format!("{id}-frozen-merge"), id,
                now_ms(), json!({"routeKey": "test-provider/test-model"}).to_string()],
        ).unwrap();
        conn.execute(
            "INSERT INTO llm_attempt_body VALUES (?1,?2)",
            rusqlite::params![
                format!("{id}-frozen-merge"),
                json!({"generation": {"max_output_tokens": 128000}, "model": {"variant": "high"}})
                    .to_string()
            ],
        )
        .unwrap();
    }

    pub(crate) fn refire_fixture_params(rt: &ManagerRuntime, id: &str, mint_only: bool) -> Value {
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        json!({
            "prompt": "", "callerKind": "primary", "callerProviderId": "provider",
            "callerDirectory": rt.core_ctx.project_root,

            "availableModels": ["mock/model"], "refire": id,
            "mode": if mint_only { "mint_only" } else { "full" },
            "roundsCap": if mint_only { Value::Null } else { json!(1) },
        })
    }

    #[tokio::test]
    async fn spec_refire_invalid_plain_section_rulings_refuse_before_recording_or_models() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let decisions = rt.store.list_spec_decisions(&source_id).unwrap().len();
        let original = rt
            .store
            .get_campaign(&source_id)
            .unwrap()
            .unwrap()
            .spec_document_json;
        for (line, code, why) in [
            ("Replace in constraints: `(as of b2b2b2b2b2b2, `runner/events.rs:20-24`, `wire.rs:40-46`)` with `corrected`", "plain_section_ruling_format", "same number of backticks"),
            ("R1. Replace in constraints: ``unclosed` with `new``", "plain_section_ruling_format", "same number of backticks"),
            ("Replace in constraints: `missing old span` with `new`", "replace_section_occurrence", "0 time(s)"),
            ("Replace in constraints: `` `missing` `` with `` `new` ``", "replace_section_occurrence", "0 time(s)"),
            ("Replace in constraints: `e` with `new`", "replace_section_occurrence", "5 time(s)"),
            ("Replace in constraints (occurrence 2): `Preserve` with `Keep`", "replace_section_occurrence", "1 time(s)"),
            ("Add to missing_section: New clause.", "append_section_target", "missing_section"),
            ("Append to missing_section: New clause.", "append_section_target", "missing_section"),
        ] {
            let path = rt.core_ctx.project_root.join("invalid-mechanical-rulings.md");
            std::fs::write(&path, line).unwrap();
            for mint_only in [false, true] {
                for input in ["rulings", "prompt_file"] {
                    let mut params = refire_fixture_params(&rt, &source_id, mint_only);
                    params[input] = json!(path);
                    let error = rt.campaign.athena_consult_op(rt.owned_campaign_ports(), params).await.expect_err("mechanical errors must refuse at refire");
                    assert_eq!(error.code, code, "{line}: {error:?}");
                    assert!(error.message.contains("so nothing was applied"), "{}", error.message);
                    assert!(error.message.contains(line), "{}", error.message);
                    assert!(error.message.contains(why), "{}", error.message);
                }
            }
        }
        assert_eq!(consult_count(&rt), before);
        assert_eq!(
            rt.store.list_spec_decisions(&source_id).unwrap().len(),
            decisions
        );
        assert_eq!(
            rt.store
                .get_campaign(&source_id)
                .unwrap()
                .unwrap()
                .spec_document_json,
            original
        );
    }

    #[tokio::test]
    async fn append_section_missing_target_refuses_typed_error_before_refire() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let decisions = rt.store.list_spec_decisions(&source_id).unwrap().len();
        for ruling in [
            format!(
                "R1. Append missing section\n```append-section\n{}\n```",
                json!({"section": "missing_section", "text": "New clause."})
            ),
            "Add to missing_section: New clause.".to_string(),
            "R1. Append to missing_section: New clause.".to_string(),
        ] {
            let path = rt.core_ctx.project_root.join("missing-append.md");
            std::fs::write(&path, ruling).unwrap();
            for mint_only in [false, true] {
                let mut params = refire_fixture_params(&rt, &source_id, mint_only);
                params["rulings"] = json!(path);
                let error = rt
                    .campaign
                    .athena_consult_op(rt.owned_campaign_ports(), params)
                    .await
                    .expect_err("append cannot create a missing section");
                assert_eq!(error.code, "append_section_target");
                assert!(
                    error.message.contains("`missing_section`"),
                    "{}",
                    error.message
                );
            }
        }
        assert_eq!(consult_count(&rt), before);
        assert_eq!(
            rt.store.list_spec_decisions(&source_id).unwrap().len(),
            decisions
        );
    }

    #[tokio::test]
    async fn wildcard_citation_in_refire_rulings_refuses_before_any_model_call() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let decisions = rt.store.list_spec_decisions(&source_id).unwrap().len();
        let path = rt.core_ctx.project_root.join("wildcard-rulings.md");
        std::fs::write(
            &path,
            "R1. Add to intent: see crates/credentials-core/src/store_secret_*.rs.",
        )
        .unwrap();
        for mint_only in [false, true] {
            let mut params = refire_fixture_params(&rt, &source_id, mint_only);
            params["rulings"] = json!(path);
            let error = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .expect_err("a wildcard citation mint would refuse must refuse at refire");
            assert_eq!(error.code, "spec_refire_rulings_invalid");
            assert!(
                error.message.contains("citation_is_directory"),
                "{}",
                error.message
            );
            assert!(error.message.contains("store_secret_"), "{}", error.message);
        }
        assert_eq!(consult_count(&rt), before);
        assert_eq!(
            rt.store.list_spec_decisions(&source_id).unwrap().len(),
            decisions
        );
    }

    #[tokio::test]
    async fn refire_append_section_normalizes_directory_citation() {
        let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
        let ruling = "```append-section\n{\"section\":\"constraints\",\"text\":\"Fence `crates/x/src/**` for this slice.\"}\n```";
        let mut params: AthenaConsultParams =
            serde_json::from_value(refire_fixture_params(&rt, &source_id, true)).unwrap();
        params.inline_refire_rulings = Some(ruling.to_string());
        let receipt = rt
            .campaign
            .spec_runtime_spec_refire_command_seam(rt.owned_campaign_ports(), params)
            .await
            .expect("a recursive directory alias must not refuse the refire");
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;

        let stored = stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
        assert_eq!(
            stored.sections["constraints"],
            "Preserve the folded constraints.\n\nFence `crates/x/src/` for this slice."
        );
        assert!(spec_ruling_application_rulings(&stored)
            .unwrap()
            .contains(ruling));
    }

    #[tokio::test]
    async fn refire_append_section_wildcard_refusal_is_compact() {
        let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
        let mut paths = (0..13)
            .map(|i| format!("crates/x/src/group{i}/*.rs"))
            .collect::<Vec<_>>();
        paths.extend(["dir/*.rs".into(), "**/x".into()]);
        let citations = paths
            .iter()
            .map(|path| format!("`{path}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let text = format!(
            "{}\nFence {citations}, and again `{}`.",
            "A long explanation. ".repeat(80),
            paths[0]
        );
        let ruling = format!(
            "```append-section\n{}\n```",
            json!({"section": "constraints", "text": text})
        );
        let mut params: AthenaConsultParams =
            serde_json::from_value(refire_fixture_params(&rt, &source_id, true)).unwrap();
        params.inline_refire_rulings = Some(ruling);
        let error = rt
            .campaign
            .spec_runtime_spec_refire_command_seam(rt.owned_campaign_ports(), params)
            .await
            .expect_err("real wildcards must still refuse the refire");

        assert_eq!(error.code, "spec_refire_rulings_invalid");
        assert!(
            error.message.len() < 800,
            "refusal was {} bytes",
            error.message.len()
        );
        assert_eq!(error.message.lines().count(), 1, "{}", error.message);
        assert_eq!(
            error.message.matches("citation_is_directory").count(),
            1,
            "{}",
            error.message
        );
        assert!(
            error.message.contains("section \"constraints\""),
            "{}",
            error.message
        );
        for path in &paths {
            assert_eq!(
                error.message.matches(path).count(),
                1,
                "missing or repeated {path}: {}",
                error.message
            );
        }
    }

    #[tokio::test]
    async fn refire_rulings_validate_replace_format_before_citations() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let decisions = rt.store.list_spec_decisions(&source_id).unwrap().len();
        let original = rt
            .store
            .get_campaign(&source_id)
            .unwrap()
            .unwrap()
            .spec_document_json;
        let path = rt
            .core_ctx
            .project_root
            .join("malformed-citation-replacement-rulings.md");
        std::fs::write(&path,
            "Replace in constraints: `The `.cortexkit/*` directory is gitignored.` with `Use tracked files for evidence.`").unwrap();
        for mint_only in [false, true] {
            for input in ["rulings", "prompt_file"] {
                let mut params = refire_fixture_params(&rt, &source_id, mint_only);
                params[input] = json!(path);
                let error = rt
                    .campaign
                    .athena_consult_op(rt.owned_campaign_ports(), params)
                    .await
                    .expect_err("nested backticks need longer delimiters");
                assert_eq!(error.code, "plain_section_ruling_format");
                assert!(
                    error.message.contains("use ``double`` backticks"),
                    "{}",
                    error.message
                );
                assert!(
                    !error.message.contains("citation_is_directory"),
                    "{}",
                    error.message
                );
            }
        }
        assert_eq!(consult_count(&rt), before);
        assert_eq!(
            rt.store.list_spec_decisions(&source_id).unwrap().len(),
            decisions
        );
        assert_eq!(
            rt.store
                .get_campaign(&source_id)
                .unwrap()
                .unwrap()
                .spec_document_json,
            original
        );
    }

    #[tokio::test]
    async fn refire_rulings_can_remove_wildcard_citations_from_constraints_prose() {
        for old in [
            "The `.cortexkit/*` directory is gitignored.",
            "The `.cortexkit/*` directory is gitignored.\nUse tracked files for evidence.",
        ] {
            let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
            let mut source =
                stored_spec_document(&rt.store.get_campaign(&source_id).unwrap().unwrap()).unwrap();
            source
                .sections
                .insert("constraints".into(), format!("Before.\n{old}\nAfter."));
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
                rusqlite::params![source_id, serde_json::to_string(&source).unwrap()],
            )
            .unwrap();
            drop(conn);
            let path = rt
                .core_ctx
                .project_root
                .join("constraints-citation-replacement-rulings.md");
            std::fs::write(
                &path,
                format!("Replace in constraints: ``{old}`` with `Use tracked files for evidence.`"),
            )
            .unwrap();
            let mut params = refire_fixture_params(&rt, &source_id, true);
            params["rulings"] = json!(path);
            let receipt = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .expect("a removed wildcard in constraints prose is not a new citation");
            let id = receipt["consultId"].as_str().unwrap();
            promote_gathered_mint_refire(&rt, id).await;
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(rt
                .campaign
                .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            drive_mint_only_merge(&rt, id).await;
            let stored =
                stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
            assert_eq!(
                stored.sections["constraints"],
                "Before.\nUse tracked files for evidence.\nAfter."
            );
            assert_eq!(
                rt.store
                    .get_spec_ruling_application(id)
                    .unwrap()
                    .unwrap()
                    .outcome,
                "applied"
            );
            assert!(ruling_pass_attempts(&rt, id).is_empty());
        }
    }

    #[tokio::test]
    async fn refire_rulings_can_remove_wildcard_citations() {
        for ruling in [
            "```replace-span\n{\"section\":\"acceptance_sketch\",\"old\":\"`.cortexkit/*`\",\"new\":\"`.cortexkit/internal-docs/`\"}\n```",
            "Replace in acceptance_sketch: `` `.cortexkit/*` `` with `` `.cortexkit/internal-docs/` ``",
        ] {
            let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
            let mut source = stored_spec_document(&rt.store.get_campaign(&source_id).unwrap().unwrap()).unwrap();
            source.sections.insert("acceptance_sketch".into(), "Read `.cortexkit/*`.".into());
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
                rusqlite::params![source_id, serde_json::to_string(&source).unwrap()]).unwrap();
            drop(conn);
            let path = rt.core_ctx.project_root.join("citation-replacement-rulings.md");
            std::fs::write(&path, ruling).unwrap();
            let mut params = refire_fixture_params(&rt, &source_id, true);
            params["rulings"] = json!(path);
            let receipt = rt.campaign.athena_consult_op(rt.owned_campaign_ports(), params).await.expect("a removed wildcard is not a new citation");
            let id = receipt["consultId"].as_str().unwrap();
            promote_gathered_mint_refire(&rt, id).await;
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(rt.campaign.drive_campaign_gather(rt.owned_campaign_ports(), &snapshot).await.unwrap());
            drive_mint_only_merge(&rt, id).await;
            let stored = stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
            assert_eq!(stored.sections["acceptance_sketch"], "Read `.cortexkit/internal-docs/`.");
            assert_eq!(rt.store.get_spec_ruling_application(id).unwrap().unwrap().outcome, "applied");
            assert!(ruling_pass_attempts(&rt, id).is_empty());

            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert_eq!(rt.campaign.cancel_spec_and_publish_failure(rt.campaign_ports(), &snapshot, CampaignPhase::Merge, "pause for fresh rulings").await.unwrap(), MutationOutcome::Applied);
            std::fs::write(&path, "```replace-section\n{\"section\":\"constraints\",\"text\":\"Fresh constraints.\"}\n```").unwrap();
            let mut params = refire_fixture_params(&rt, id, true);
            params["rulings"] = json!(path);
            let receipt = rt.campaign.athena_consult_op(rt.owned_campaign_ports(), params).await.expect("a second refire accepts fresh rulings");
            let next_id = receipt["consultId"].as_str().unwrap();
            promote_gathered_mint_refire(&rt, next_id).await;
            let snapshot = rt.store.get_consult_snapshot(next_id).unwrap().unwrap();
            assert!(rt.campaign.drive_campaign_gather(rt.owned_campaign_ports(), &snapshot).await.unwrap());
            drive_mint_only_merge(&rt, next_id).await;
            let stored = stored_spec_document(&rt.store.get_campaign(next_id).unwrap().unwrap()).unwrap();
            assert_eq!(rt.store.get_spec_ruling_application(next_id).unwrap().unwrap().outcome, "applied");
            assert_eq!(stored.sections["acceptance_sketch"], "Read `.cortexkit/internal-docs/`.");
            assert_eq!(stored.sections["acceptance_sketch"].matches("`.cortexkit/internal-docs/`").count(), 1);
            assert_eq!(stored.sections["constraints"], "Fresh constraints.");
            let projection = spec_ruling_application_rulings(&stored).unwrap();
            assert!(projection.contains(ruling), "the historical ruling remains available for audit: {projection}");
            assert!(projection.contains("Fresh constraints."));
            assert!(ruling_pass_attempts(&rt, next_id).is_empty());
        }
    }

    #[tokio::test]
    async fn mixed_mechanical_refire_preserves_unselected_open_questions() {
        let no_questions = "No outstanding design questions. The tables in constraints and acceptance_sketch list every recipe with its photo, text, ingredients and test. Ask the head if the work meets a new design or fence decision.";
        for questions in [no_questions, "- Which route should the list use?"] {
            let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
            let mut source =
                stored_spec_document(&rt.store.get_campaign(&source_id).unwrap().unwrap()).unwrap();
            source.mint = SpecMintPolicy::Owner;
            source
                .sections
                .insert("open_questions".into(), questions.into());
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
                rusqlite::params![source_id, serde_json::to_string(&source).unwrap()],
            )
            .unwrap();
            drop(conn);

            let rulings = r#"#### R10. Clarify the constraints

```replace-span
{"section":"constraints","old":"Preserve the folded constraints.","new":"Keep the saved list visible."}
```

#### R11. Extend the constraints

```append-section
{"section":"constraints","text":"Preserve the existing route."}
```

#### R12. Extend the acceptance sketch

```append-section
{"section":"acceptance_sketch","text":"Check the empty state."}
```"#;
            let path = rt.core_ctx.project_root.join("mechanical-rulings.md");
            std::fs::write(&path, rulings).unwrap();
            let mut params = refire_fixture_params(&rt, &source_id, true);
            params["rulings"] = json!(path);
            let receipt = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .unwrap();
            let id = receipt["consultId"].as_str().unwrap();
            promote_gathered_mint_refire(&rt, id).await;
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(rt
                .campaign
                .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            drive_mint_only_merge(&rt, id).await;

            let record = rt.store.get_spec_ruling_application(id).unwrap().unwrap();
            assert_eq!(
                record.outcome, "applied",
                "{questions:?}: {:?}",
                record.reason
            );
            assert!(ruling_pass_attempts(&rt, id).is_empty());
            assert_eq!(
                record.ledger["unchanged_section_hashes"]["open_questions"],
                sha256_bytes(questions.as_bytes())
            );
            let stored =
                stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
            assert_eq!(
                stored.sections["open_questions"].as_bytes(),
                questions.as_bytes()
            );
            assert_eq!(
                stored.sections["constraints"],
                "Keep the saved list visible.\n\nPreserve the existing route."
            );
            assert_eq!(
                stored.sections["acceptance_sketch"],
                "Refire retains the fold.\n\nCheck the empty state."
            );
        }
    }

    #[tokio::test]
    async fn refire_chain_applies_an_append_fence_once() {
        let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
        let path = rt.core_ctx.project_root.join("append-chain-rulings.md");
        let historical = "```append-section\n{\"section\":\"constraints\",\"text\":\"Historical addition.\"}\n```";
        std::fs::write(&path, historical).unwrap();
        let mut params = refire_fixture_params(&rt, &source_id, true);
        params["rulings"] = json!(path);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;
        let first = stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
        assert_eq!(
            first.sections["constraints"],
            "Preserve the folded constraints.\n\nHistorical addition."
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .cancel_spec_and_publish_failure(
                    rt.campaign_ports(),
                    &snapshot,
                    CampaignPhase::Merge,
                    "pause for fresh rulings"
                )
                .await
                .unwrap(),
            MutationOutcome::Applied
        );

        std::fs::write(&path, "```append-section\n{\"section\":\"acceptance_sketch\",\"text\":\"Fresh acceptance.\"}\n```").unwrap();
        let mut params = refire_fixture_params(&rt, id, true);
        params["rulings"] = json!(path);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let next_id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, next_id).await;
        let snapshot = rt.store.get_consult_snapshot(next_id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, next_id).await;
        let stored =
            stored_spec_document(&rt.store.get_campaign(next_id).unwrap().unwrap()).unwrap();
        assert_eq!(
            rt.store
                .get_spec_ruling_application(next_id)
                .unwrap()
                .unwrap()
                .outcome,
            "applied"
        );
        assert_eq!(
            stored.sections["constraints"],
            first.sections["constraints"]
        );
        assert_eq!(
            stored.sections["constraints"]
                .matches("Historical addition.")
                .count(),
            1
        );
        assert_eq!(
            stored.sections["acceptance_sketch"],
            "Refire retains the fold.\n\nFresh acceptance."
        );
        let projection = spec_ruling_application_rulings(&stored).unwrap();
        assert!(projection.contains(historical), "{projection}");
        assert!(projection.contains("Fresh acceptance."));
    }

    #[tokio::test]
    async fn refire_rulings_refuse_wildcard_citations_in_new_spans() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let decisions = rt.store.list_spec_decisions(&source_id).unwrap().len();
        let path = rt.core_ctx.project_root.join("new-wildcard-rulings.md");
        for ruling in [
            "```replace-span\n{\"section\":\"acceptance_sketch\",\"old\":\"Refire retains the fold.\",\"new\":\"`.cortexkit/*`\"}\n```",
            "Replace in acceptance_sketch: `Refire retains the fold.` with `` `.cortexkit/*` ``",
            "Replace in constraints: `Preserve the folded constraints.` with ``The `.cortexkit/*` directory is gitignored.``",
        ] {
            std::fs::write(&path, ruling).unwrap();
            for mint_only in [false, true] {
                let mut params = refire_fixture_params(&rt, &source_id, mint_only);
                params["rulings"] = json!(path);
                let error = rt.campaign.athena_consult_op(rt.owned_campaign_ports(), params).await.expect_err("a replacement must not introduce a wildcard citation");
                assert_eq!(error.code, "spec_refire_rulings_invalid");
                assert!(error.message.contains("citation_is_directory"), "{}", error.message);
                assert!(error.message.contains(".cortexkit/*"), "{}", error.message);
            }
        }
        assert_eq!(consult_count(&rt), before);
        assert_eq!(
            rt.store.list_spec_decisions(&source_id).unwrap().len(),
            decisions
        );
    }

    async fn canceled_refire_fixture(
        with_route: bool,
        ran_round: bool,
        with_rulings: bool,
    ) -> (Arc<ManagerRuntime>, String, String) {
        canceled_refire_fixture_on(runtime(), with_route, ran_round, with_rulings).await
    }

    async fn canceled_refire_fixture_on(
        rt: Arc<ManagerRuntime>,
        with_route: bool,
        ran_round: bool,
        with_rulings: bool,
    ) -> (Arc<ManagerRuntime>, String, String) {
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let source_id = "ct_cancelled_lineage_root";
        seed_prefixed_owner_answer(&rt, source_id, "park for chair rulings", now_ms());
        let document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                (
                    "intent".to_string(),
                    "Preserve the original folded intent. Implement `src/only.rs`.".to_string(),
                ),
                (
                    "constraints".to_string(),
                    "Preserve the folded constraints.".to_string(),
                ),
                (
                    "acceptance_sketch".to_string(),
                    "Refire retains the fold.".to_string(),
                ),
                ("non_goals".to_string(), "No automatic restart.".to_string()),
                ("open_questions".to_string(), "- None.".to_string()),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET spec_draft_path=?2,spec_document_json=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
            rusqlite::params![source_id, rt.core_ctx.project_root.join("cancelled-root.md").to_string_lossy(), serde_json::to_string(&document).unwrap()]).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)", rusqlite::params![source_id, json!({"schema": 1, "route": "spec", "class": "SPEC", "evidence_mode": "hybrid", "execution_mode": "full-session", "panel_spec": {"size": 2, "iq_floor": 88.0, "diversity": "family", "class": "SPEC"}, "gather": false, "spec": {"draft_path": "cancelled-root.md", "complexity_estimate": "small", "rigor_assessed": "r1"}}).to_string(), format!("mechanical-{source_id}-classify"), now_ms()]).unwrap();
        let snapshot = rt.store.get_consult_snapshot(source_id).unwrap().unwrap();
        rt.campaign
            .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
            .await
            .unwrap();

        drop(conn);
        let rulings = rt.core_ctx.project_root.join("cancelled-rulings.md");
        std::fs::write(&rulings, "Retain the cancellation lineage ruling.").unwrap();
        let params = |id: &str| {
            json!({
                "prompt": "", "callerKind": "primary", "callerProviderId": "provider",
                "callerDirectory": rt.core_ctx.project_root,

                "availableModels": ["mock/model"], "refire": id,
            })
        };
        if with_route {
            seed_frozen_spec_aggregator(&rt, source_id);
        }
        let mut first_params = params(source_id);
        if with_rulings {
            first_params["rulings"] = json!(rulings);
        }
        let first = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), first_params)
            .await
            .unwrap();
        let cancelled_id = first["consultId"]
            .as_str()
            .expect("first refire receipt has consult ID");
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET caller_project_id=(SELECT caller_project_id FROM consult WHERE consult_id=?2),caller_project_id_provisional=(SELECT caller_project_id_provisional FROM consult WHERE consult_id=?2),caller_project_id_provisional_since=(SELECT caller_project_id_provisional_since FROM consult WHERE consult_id=?2) WHERE consult_id=?1", rusqlite::params![source_id, cancelled_id]).unwrap();
        drop(conn);
        for _ in 0..2 {
            let snapshot = rt
                .store
                .get_consult_snapshot(cancelled_id)
                .unwrap()
                .unwrap();
            assert!(rt
                .campaign
                .drive_consult_classify(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        }
        if ran_round {
            // Start a real round through the store CAS, rather than inferring
            // activity from the successor's current (later canceled) phase.
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE consult SET phase='spec_rounds_pending' WHERE consult_id=?1",
                [cancelled_id],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase='spec_rounds_pending' WHERE campaign_id=?1",
                [cancelled_id],
            )
            .unwrap();
            let campaign = rt
                .campaign
                .ensure_campaign_lease(rt.campaign_ports(), cancelled_id, now_ms())
                .unwrap();
            assert_eq!(rt.store.open_spec_round(&prefrontal_core::campaign::types::OpenSpecRoundInput {
                campaign_id: cancelled_id.to_string(), expected_generation: campaign.lease_generation,
                expected_phase_epoch: campaign.phase_epoch, expected_phase: campaign.phase, round: 0,
                panel: prefrontal_core::consult::PanelRoundInput {
                    consult_id: cancelled_id.to_string(), round: 0,
                    panel_json: json!([{"route_key": "test-provider/test-model", "prompt_params": {}}]).to_string(),
                    runner_up_json: "[]".into(), admission_snapshot_ref: "test".into(),
                    shortfall_json: None, selection_meta_json: Some("{}".into()),
                }, now: now_ms(),
            }).unwrap(), MutationOutcome::Applied);
        }
        let snapshot = rt
            .store
            .get_consult_snapshot(cancelled_id)
            .unwrap()
            .expect("first refire consult exists");
        let campaign = rt
            .store
            .get_campaign(cancelled_id)
            .unwrap()
            .expect("first refire campaign exists");
        assert_eq!(
            rt.campaign
                .cancel_spec_and_publish_failure(
                    rt.campaign_ports(),
                    &snapshot,
                    campaign.phase,
                    "canceled"
                )
                .await
                .unwrap(),
            MutationOutcome::Applied
        );
        let cancelled = rt.store.get_campaign(cancelled_id).unwrap().unwrap();
        assert_eq!(cancelled.phase, CampaignPhase::Failed);
        assert_eq!(cancelled.terminal_outcome.as_deref(), Some("canceled"));
        let cancelled_id = cancelled_id.to_string();
        (rt, source_id.to_string(), cancelled_id)
    }

    #[tokio::test]
    async fn cancel_before_round_releases_supersession_and_source_refires_with_rounds_zero() {
        let (rt, source_id, cancelled_id) = canceled_refire_fixture(true, false, true).await;
        let cancelled = rt.store.get_campaign(&cancelled_id).unwrap().unwrap();
        let view = rt
            .campaign
            .consult
            .get_query(rt.as_ref(), json!({"consultId": cancelled_id}))
            .unwrap();
        assert_eq!(
            view["currentPhase"]["phase"],
            cancelled.presented_phase_token()
        );
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &source_id, true),
            )
            .await
            .expect("pre-round cancellation releases the source for a rounds: 0 fire");
        assert!(rt
            .store
            .spec_refire_superseding_successor(&source_id)
            .unwrap()
            .is_none());
        let releases = rt.store.list_spec_decisions(&source_id).unwrap();
        assert!(releases.iter().any(|event| event.trigger.as_deref()
            == Some("spec_refire_supersession_released")
            && event
                .payload_text
                .contains("canceled before its first panel round")));
        let mint_id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, mint_id).await;
        assert_eq!(
            rt.store
                .get_campaign(mint_id)
                .unwrap()
                .unwrap()
                .spec_rounds_used,
            0
        );
        assert_eq!(
            rt.store
                .spec_refire_superseding_successor(&source_id)
                .unwrap()
                .as_deref(),
            Some(mint_id),
            "a new promotion installs a new fence after release"
        );
        let second = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &cancelled_id, false),
            )
            .await
            .expect("cancelled successor remains refire eligible");
        let successor_id = second["consultId"]
            .as_str()
            .expect("second refire receipt has consult ID");
        for _ in 0..2 {
            let snapshot = rt
                .store
                .get_consult_snapshot(successor_id)
                .unwrap()
                .unwrap();
            assert!(rt
                .campaign
                .drive_consult_classify(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        }
        let successor = rt
            .store
            .get_campaign(successor_id)
            .unwrap()
            .expect("second refire campaign exists");
        let draft = std::fs::read_to_string(
            successor
                .spec_draft_path
                .as_ref()
                .expect("second refire stores draft path"),
        )
        .unwrap();
        assert!(draft.contains("Preserve the original folded intent."));
        assert!(draft.contains("Preserve the folded constraints."));
        assert!(draft.contains("Retain the cancellation lineage ruling."));
    }

    #[tokio::test]
    async fn refired_spec_gather_gets_frozen_draft_inline_without_a_file_read() {
        let rt = runtime();
        let root = &rt.core_ctx.project_root;
        crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(root);
        std::fs::write(
            root.join(".git/info/exclude"),
            "/.cortexkit/\n/cancelled-rulings.md\n/*.db\n/*.db-*\n/*.lease\n",
        )
        .unwrap();
        let (rt, _, source_id) = canceled_refire_fixture_on(rt, true, false, true).await;
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &source_id, false),
            )
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        for _ in 0..2 {
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(rt
                .campaign
                .drive_consult_classify(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        }
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!(consult.phase, ConsultPhase::Gather.into());
        let draft_path = campaign.spec_draft_path.as_deref().unwrap();
        let relative = Path::new(draft_path)
            .strip_prefix(rt.core_ctx.project_root.canonicalize().unwrap())
            .unwrap();
        assert!(relative.starts_with(".cortexkit/prefrontal/drafts"));
        let evidence_root = rt
            .campaign
            .evidence_read_root(rt.campaign_ports(), &consult)
            .await
            .unwrap();
        assert_ne!(evidence_root, rt.core_ctx.project_root);
        assert!(!evidence_root.join(relative).exists());

        let draft = std::fs::read_to_string(draft_path).unwrap();
        assert!(draft.contains("Retain the cancellation lineage ruling."));
        std::fs::remove_file(draft_path).unwrap();
        let prompt = rt
            .campaign
            .initial_gather_prompt(rt.campaign_ports(), &consult)
            .unwrap();
        assert!(
            prompt.contains(&draft),
            "gatherer needs the frozen draft, including rulings, in its prompt"
        );
        assert!(
            !prompt.contains(relative.to_str().unwrap()),
            "gatherer must not be pointed at the ignored draft"
        );
        rt.campaign
            .reclaim_consult_evidence_worktree(&consult)
            .await;
    }

    #[tokio::test]
    async fn cancelled_successor_rounds_zero_mints_using_inherited_aggregator_route() {
        let (rt, source_id, cancelled_id) = canceled_refire_fixture(true, false, false).await;
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &cancelled_id, true),
            )
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;
        let attempt = mint_only_generation_attempts(&rt, id)
            .pop()
            .expect("ancestor route prepares generation");
        assert_eq!(
            frozen_attempt_route_key(&attempt).as_deref(),
            Some("test-provider/test-model")
        );
        let payload = frozen_payload(&rt, &attempt);
        assert!(
            payload["generation"].get("max_output_tokens").is_none(),
            "{payload}"
        );
        assert_eq!(payload["model"]["variant"], "high");
        assert!(rt
            .store
            .get_consult_snapshot(&cancelled_id)
            .unwrap()
            .unwrap()
            .attempts
            .iter()
            .all(|a| a.phase != ConsultPhase::Merge));
        assert_eq!(
            rt.campaign
                .spec_mint_only_source_route(rt.campaign_ports(), &cancelled_id)
                .unwrap(),
            rt.campaign
                .spec_mint_only_source_route(rt.campaign_ports(), &source_id)
                .unwrap()
        );
        let attempt = acknowledge_send(&rt, &attempt, now_ms());
        assert!(rt.campaign.harvest_spec_mint_only_aggregator(
            rt.campaign_ports(),
            &attempt,
            Some(&json!({"slice_plan": owner_candidate_plan()}).to_string()),
            now_ms()
        ));
        for drive in 0..3 {
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(match drive {
                0 => rt
                    .campaign
                    .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                1 => rt
                    .campaign
                    .spec_drive_mint_pending_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                _ => rt
                    .campaign
                    .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
            });
        }
        assert!(!rt.store.list_campaign_items(id).unwrap().is_empty());
        assert_eq!(
            rt.store.get_campaign(id).unwrap().unwrap().spec_rounds_used,
            0
        );
        assert!(rt.store.list_spec_rounds(id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_campaign_rounds_zero_mints_its_fold_and_refire_rulings() {
        for reason in ["spec_panel_exhausted", "spec_gather_failed"] {
            let rt = runtime();
            let source_id = "ct_failed_fold";
            create_test_campaign(&rt, source_id, now_ms());
            seed_frozen_spec_aggregator(&rt, source_id);
            let document = SpecDocument {
                schema: 1,
                append_only_files: Vec::new(),
                read_only: Vec::new(),
                fence_units: None,
                sections: BTreeMap::from([
                    (
                        "intent".into(),
                        "Implement `src/only.rs` from the retained fold.".into(),
                    ),
                    ("constraints".into(), "The original constraints.".into()),
                    (
                        "acceptance_sketch".into(),
                        "The only module passes its test.".into(),
                    ),
                    ("non_goals".into(), "No unrelated changes.".into()),
                    ("open_questions".into(), "- None.".into()),
                ]),
                validation_notes: Vec::new(),
                mint: SpecMintPolicy::Auto,
            };
            let root_draft = rt.core_ctx.project_root.join("failed-fold.md");
            std::fs::write(
                &root_draft,
                crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
            )
            .unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE campaign SET phase='fanout',spec_rounds_used=3,spec_draft_path=?2,spec_document_json=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
                rusqlite::params![source_id, root_draft.to_string_lossy(), serde_json::to_string(&document).unwrap()],
            ).unwrap();
            conn.execute(
                "UPDATE consult SET phase='fanout' WHERE consult_id=?1",
                [source_id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)",
                rusqlite::params![source_id, json!({"schema": 1, "route": "spec", "class": "SPEC", "evidence_mode": "hybrid", "execution_mode": "full-session", "panel_spec": {"size": 2, "iq_floor": 88.0, "diversity": "family", "class": "SPEC"}, "gather": false, "spec": {"draft_path": "failed-fold.md", "complexity_estimate": "small", "rigor_assessed": "r1"}}).to_string(), format!("mechanical-{source_id}-classify"), now_ms()],
            ).unwrap();
            drop(conn);
            let snapshot = rt.store.get_consult_snapshot(source_id).unwrap().unwrap();
            assert_eq!(
                rt.campaign
                    .cancel_spec_and_publish_failure(
                        rt.campaign_ports(),
                        &snapshot,
                        CampaignPhase::Fanout,
                        reason
                    )
                    .await
                    .unwrap(),
                MutationOutcome::Applied
            );
            assert_eq!(
                rt.store.get_campaign(source_id).unwrap().unwrap().phase,
                CampaignPhase::Failed
            );
            assert!(rt
                .store
                .latest_spec_decision(source_id, SpecDecisionKind::OwnerAnswer)
                .unwrap()
                .is_none());

            let ruling = rt.core_ctx.project_root.join("failed-fold-rulings.md");
            let ruled_constraints = "Use the owner's corrected constraints.";
            std::fs::write(
                &ruling,
                format!(
                    "R1. Replace constraints verbatim.\n```replace-section\n{}\n```\n",
                    json!({"section": "constraints", "text": ruled_constraints})
                ),
            )
            .unwrap();
            let mut params = refire_fixture_params(&rt, source_id, true);
            params["callerSession"] = json!("refiring-owner");
            params["rulings"] = json!(ruling);
            let receipt = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .expect("a failed folded campaign needs no prior owner answer");
            let id = receipt["consultId"].as_str().unwrap();
            promote_gathered_mint_refire(&rt, id).await;
            let consult = rt.store.get_consult(id).unwrap().unwrap();
            let decision = rt
                .store
                .latest_spec_decision(id, SpecDecisionKind::OwnerAnswer)
                .unwrap()
                .unwrap();
            assert_eq!(decision.verdict, Some(SpecDecisionVerdict::FoldAndMint));
            assert_eq!(
                decision.trigger.as_deref(),
                Some(format!("{SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX}{source_id}").as_str())
            );
            assert_eq!(decision.actor, "campaign_owner");
            let payload: Value = serde_json::from_str(&decision.payload_text).unwrap();
            assert_eq!(payload["firing_session"], "refiring-owner");
            assert_eq!(payload["fired_at_ms"], consult.created_at);

            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(rt
                .campaign
                .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            // Replacing constraints commits first; slice planning reads the corrected spec on the next drive.
            drive_mint_only_merge(&rt, id).await;
            drive_mint_only_merge(&rt, id).await;
            let attempt = mint_only_generation_attempts(&rt, id)
                .pop()
                .expect("mint-only slice planning starts");
            let prompt = frozen_payload(&rt, &attempt)["prompt"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(prompt.contains("Implement `src/only.rs` from the retained fold."));
            assert!(prompt.contains(ruled_constraints));
            assert!(!prompt.contains("The original constraints."));
            let sent = acknowledge_send(&rt, &attempt, now_ms());
            assert!(rt.campaign.harvest_spec_mint_only_aggregator(
                rt.campaign_ports(),
                &sent,
                Some(&json!({"slice_plan": owner_candidate_plan()}).to_string()),
                now_ms()
            ));
            for drive in 0..3 {
                let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
                assert!(match drive {
                    0 => rt
                        .campaign
                        .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
                        .await
                        .unwrap(),
                    1 => rt
                        .campaign
                        .spec_drive_mint_pending_seam(rt.owned_campaign_ports(), &snapshot)
                        .await
                        .unwrap(),
                    _ => rt
                        .campaign
                        .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
                        .await
                        .unwrap(),
                });
            }
            assert!(
                !rt.store.list_campaign_items(id).unwrap().is_empty(),
                "{reason} refire must mint work items"
            );
            assert_eq!(
                rt.store.get_campaign(id).unwrap().unwrap().spec_rounds_used,
                0
            );
            assert!(rt.store.list_panel_rounds(id).unwrap().is_empty());
            assert!(rt.store.list_spec_rounds(id).unwrap().is_empty());
            assert_eq!(
                rt.store
                    .list_spec_decisions(id)
                    .unwrap()
                    .iter()
                    .filter(|d| d.kind == SpecDecisionKind::OwnerAnswer)
                    .count(),
                1,
                "promotion and gather must converge on one fire decision"
            );
        }
    }

    #[tokio::test]
    async fn fresh_refire_rulings_do_not_replay_stale_prompt_guidance() {
        let (rt, _, source) = canceled_refire_fixture(true, false, true).await;
        let prior = "Stale unlabelled guidance.\n\n```append-section\n{\"section\":\"constraints\",\"text\":\"Keep the old fenced edit.\"}\n```\n\nR15. Keep the older numbered ruling.";
        let campaign = rt.store.get_campaign(&source).unwrap().unwrap();
        rt.campaign
            .retain_spec_refire_ruling_inputs(
                rt.campaign_ports(),
                &campaign,
                vec![("work prompt".into(), prior.into(), false)],
            )
            .unwrap();
        let path = rt.core_ctx.project_root.join("corrected-rulings.md");
        std::fs::write(&path, "R16. Keep caller compatibility.").unwrap();
        let mut params = refire_fixture_params(&rt, &source, false);
        params["rulings"] = json!(path);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let successor = receipt["consultId"].as_str().unwrap();
        let draft = rt
            .store
            .get_spec_draft_snapshot(successor)
            .unwrap()
            .unwrap();
        let text = std::str::from_utf8(&draft.draft_bytes).unwrap();
        assert!(text.contains("R16. Keep caller compatibility."), "{text}");
        assert!(
            !text.contains("Retain the cancellation lineage ruling."),
            "{text}"
        );
        assert!(!text.contains("Stale unlabelled guidance."), "{text}");
        assert!(text.contains("Keep the old fenced edit."), "{text}");
        assert!(
            text.contains("R15. Keep the older numbered ruling."),
            "{text}"
        );
        assert!(rt
            .store
            .list_spec_decisions(&source)
            .unwrap()
            .iter()
            .any(|d| d.payload_text == prior));
    }

    #[tokio::test]
    async fn prompt_file_refire_applies_the_files_rulings() {
        let rt = runtime();
        let source_id = "ct_prompt_file_fold";
        create_test_campaign(&rt, source_id, now_ms());
        seed_frozen_spec_aggregator(&rt, source_id);
        let document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                (
                    "intent".into(),
                    "Implement `src/only.rs` from the retained fold.".into(),
                ),
                ("constraints".into(), "The original constraints.".into()),
                (
                    "acceptance_sketch".into(),
                    "The only module passes its test.".into(),
                ),
                ("non_goals".into(), "No unrelated changes.".into()),
                ("open_questions".into(), "- None.".into()),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        let root_draft = rt.core_ctx.project_root.join("prompt-file-fold.md");
        std::fs::write(
            &root_draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET phase='fanout',spec_rounds_used=3,spec_draft_path=?2,spec_document_json=?3,spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
            rusqlite::params![source_id, root_draft.to_string_lossy(), serde_json::to_string(&document).unwrap()],
        ).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout' WHERE consult_id=?1",
            [source_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)",
            rusqlite::params![source_id, json!({"schema":1,"route":"spec","class":"SPEC","evidence_mode":"hybrid","execution_mode":"full-session","panel_spec":{"size":2,"iq_floor":88.0,"diversity":"family","class":"SPEC"},"gather":false,"spec":{"draft_path":"prompt-file-fold.md","complexity_estimate":"small","rigor_assessed":"r1"}}).to_string(), format!("mechanical-{source_id}-classify"), now_ms()],
        ).unwrap();
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(source_id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .cancel_spec_and_publish_failure(
                    rt.campaign_ports(),
                    &snapshot,
                    CampaignPhase::Fanout,
                    "spec_panel_exhausted"
                )
                .await
                .unwrap(),
            MutationOutcome::Applied
        );
        let ruling = rt.core_ctx.project_root.join("prompt-file-rulings.md");
        std::fs::write(&ruling, "R1. Replace in constraints: `The original constraints.` with `Use the owner's corrected constraints.`").unwrap();
        let mut params = refire_fixture_params(&rt, source_id, true);
        params["prompt_file"] = json!(ruling);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .expect("a prompt file refire records its rulings");
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;
        drive_mint_only_merge(&rt, id).await;
        let attempt = mint_only_generation_attempts(&rt, id)
            .pop()
            .expect("mint-only slice planning starts");
        let prompt = frozen_payload(&rt, &attempt)["prompt"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            prompt.contains("Use the owner's corrected constraints."),
            "{prompt}"
        );
        // The ruling text quotes the span it replaces, so only the stored fold
        // proves the section body itself changed.
        let minted: SpecDocument = serde_json::from_str(
            &rt.store
                .get_campaign(id)
                .unwrap()
                .unwrap()
                .spec_document_json,
        )
        .unwrap();
        assert_eq!(
            minted.sections.get("constraints").map(String::as_str),
            Some("Use the owner's corrected constraints.")
        );
    }

    #[tokio::test]
    async fn double_backtick_refire_replacements_change_stored_sections_and_report() {
        let (rt, source_id, _) = canceled_refire_fixture(true, false, false).await;
        let mut source =
            stored_spec_document(&rt.store.get_campaign(&source_id).unwrap().unwrap()).unwrap();
        source
            .sections
            .insert("constraints".into(), "Keep `mode` then `mode`.".into());
        source.sections.insert(
            "acceptance_sketch".into(),
            "Read `.cortexkit/internal-docs/old.md`.".into(),
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![source_id, serde_json::to_string(&source).unwrap()],
        )
        .unwrap();
        drop(conn);
        let path = rt.core_ctx.project_root.join("double-backtick-rulings.md");
        std::fs::write(&path, "R1. Replace in constraints (occurrence 2): `` `mode` `` with `` `strict` ``\n\nR2. Replace in acceptance_sketch: ``Read `.cortexkit/internal-docs/old.md`.`` with ``Read `.cortexkit/internal-docs/new.md`.``").unwrap();
        let mut params = refire_fixture_params(&rt, &source_id, true);
        params["rulings"] = json!(path);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;
        let stored = stored_spec_document(&rt.store.get_campaign(id).unwrap().unwrap()).unwrap();
        assert_eq!(stored.sections["constraints"], "Keep `mode` then `strict`.");
        assert_eq!(
            stored.sections["acceptance_sketch"],
            "Read `.cortexkit/internal-docs/new.md`."
        );
        let record = rt.store.get_spec_ruling_application(id).unwrap().unwrap();
        assert_eq!(record.outcome, "applied", "{:?}", record.reason);
        assert_eq!(
            record.ledger["ruling_dispositions"],
            json!({"R1":"replaced", "R2":"replaced"})
        );
        assert!(ruling_pass_attempts(&rt, id).is_empty());
        let report = std::fs::read_to_string(spec_ruling_application_report_path(
            &project_report_folder(&rt),
            id,
        ))
        .unwrap();
        for section in ["constraints", "acceptance_sketch"] {
            let body = &stored.sections[section];
            assert!(
                !body.contains("Replace in"),
                "an edit line must not be appended as prose"
            );
            let row = report
                .lines()
                .find(|line| line.starts_with(&format!("| {section} |")))
                .expect("a report row for the stored section");
            assert!(
                row.ends_with(&format!(
                    "| {} | {} |",
                    body.len(),
                    sha256_bytes(body.as_bytes())
                )),
                "{report}"
            );
        }
    }

    #[tokio::test]
    async fn prompt_and_prompt_file_together_is_refused_by_name() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let path = rt.core_ctx.project_root.join("prompt-file-combo.md");
        std::fs::write(&path, "R1. Add to intent: a filed ruling.").unwrap();
        let mut params = refire_fixture_params(&rt, &source_id, false);
        params["prompt"] = json!("inline rulings");
        params["prompt_file"] = json!(path);
        let error = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .expect_err("prompt and prompt_file are exclusive");
        assert_eq!(error.code, "spec_refire_rulings_invalid");
        assert!(error.message.contains("prompt_file"), "{}", error.message);
        assert!(error.message.contains("prompt"), "{}", error.message);
        assert_eq!(consult_count(&rt), before);
    }

    #[tokio::test]
    async fn spec_refire_rulings_outside_project_or_through_symlink_are_refused() {
        let (rt, _, source_id) = canceled_refire_fixture(true, false, false).await;
        let before = consult_count(&rt);
        let outside = prefrontal_core_store::ScratchDir::new("outside-caller-rulings");
        let path = outside.path().join("rulings.md");
        std::fs::write(&path, "R1. Add to intent: a filed ruling.").unwrap();
        let mut files = vec![path.clone()];
        #[cfg(unix)]
        {
            let link = rt.core_ctx.project_root.join("linked-rulings.md");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            files.push(link);
        }
        let caller = rt.core_ctx.project_root.canonicalize().unwrap();
        let caller = prefrontal_process::strip_windows_verbatim_prefix(&caller);
        let expected = format!(
            "the rulings file must be in one of this project's folders: {}",
            caller.display()
        );
        for field in ["prompt_file", "rulings"] {
            for path in &files {
                let mut params = refire_fixture_params(&rt, &source_id, true);
                params[field] = json!(path);
                let error = rt
                    .campaign
                    .athena_consult_op(rt.owned_campaign_ports(), params)
                    .await
                    .expect_err("a rulings file cannot read outside the project");
                assert_eq!(error.code, "spec_refire_rulings_invalid");
                assert_eq!(error.message, expected);
            }
        }
        assert_eq!(consult_count(&rt), before);
    }

    async fn edited_draft_park_fixture() -> (
        Arc<ManagerRuntime>,
        &'static str,
        PathBuf,
        BTreeMap<String, String>,
    ) {
        let rt = runtime();
        let source = "ct_edited_draft_mint_park";
        create_test_campaign(&rt, source, now_ms());
        seed_frozen_spec_aggregator(&rt, source);
        seed_fenced_file(&rt.core_ctx.project_root, "src/only.rs");
        let sections = BTreeMap::from([
            (
                "intent".to_string(),
                "Implement `src/**` from the retained fold.".to_string(),
            ),
            (
                "constraints".into(),
                "The original constraints are intentionally much longer. ".repeat(100),
            ),
            (
                "acceptance_sketch".into(),
                "The only module passes its test.".into(),
            ),
            ("non_goals".into(), "No unrelated changes.".into()),
            ("open_questions".into(), "- None.".into()),
            (
                "design".into(),
                "The wildcard citation `src/**` names the work.".into(),
            ),
        ]);
        let document = SpecDocument {
            sections: sections.clone(),
            ..SpecDocument::new()
        };
        let draft = rt.core_ctx.project_root.join("edited-draft.md");
        std::fs::write(
            &draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='mint',round=-1 WHERE consult_id=?1",
            [source],
        )
        .unwrap();
        conn.execute("UPDATE campaign SET phase='mint',round_cursor=-1,spec_draft_path=?2,spec_document_json=?3,slice_plan_json=?4,spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
            rusqlite::params![source, draft.to_string_lossy(), serde_json::to_string(&document).unwrap(), owner_candidate_plan().to_string()]).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical) VALUES (?1,?2,NULL,0,?3,?4,1)",
            rusqlite::params![source, json!({"schema":1,"route":"spec","class":"SPEC","evidence_mode":"hybrid","execution_mode":"full-session","panel_spec":{"size":2,"iq_floor":88.0,"diversity":"family","class":"SPEC"},"gather":false,"spec":{"draft_path":"edited-draft.md","complexity_estimate":"small","rigor_assessed":"r1"}}).to_string(), format!("mechanical-{source}-classify"), now_ms()]).unwrap();
        drop(conn);
        authorize_test_spec_mint(&rt, source, now_ms());
        let snapshot = rt.store.get_consult_snapshot(source).unwrap().unwrap();
        assert!(!rt
            .campaign
            .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert!(
            AskStore::get(rt.store.as_ref(), &mint_citation_park_ask_id(source))
                .unwrap()
                .is_some()
        );
        let mut edited = sections
            .into_iter()
            .map(|(key, value)| (key, format!("\r\n{value}  \r\n\r\n")))
            .collect::<BTreeMap<_, _>>();
        edited.insert(
            "intent".into(),
            "\r\nImplement `src/only.rs` from the edited draft.  \r\n\r\n".into(),
        );
        edited.insert(
            "design".into(),
            "\r\nThe concrete citation is `src/only.rs`.  \r\n\r\n".into(),
        );
        edited.insert(
            "constraints".into(),
            "\r\nKeep callers working.  \r\n\r\n".into(),
        );
        let body = edited
            .iter()
            .map(|(key, value)| format!("## {key}\r\n{value}"))
            .collect::<String>();
        std::fs::write(
            &draft,
            format!("---\r\ntitle: Edited draft\r\nstatus: draft\r\n---\r\n{body}"),
        )
        .unwrap();
        (rt, source, draft, edited)
    }

    #[tokio::test]
    async fn spec_refire_edited_draft_outside_project_or_through_symlink_is_refused() {
        let (rt, source, draft, _) = edited_draft_park_fixture().await;
        let before = consult_count(&rt);
        let outside = prefrontal_core_store::ScratchDir::new("outside-project-edited-draft");
        let path = outside.path().join("draft.md");
        std::fs::copy(&draft, &path).unwrap();
        let mut files = vec![path.clone()];
        #[cfg(unix)]
        {
            let link = rt.core_ctx.project_root.join("linked-edited-draft.md");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            files.push(link);
        }
        let caller = rt.core_ctx.project_root.canonicalize().unwrap();
        let caller = prefrontal_process::strip_windows_verbatim_prefix(&caller);
        let expected = format!(
            "- the draft must be in one of this project's folders: {}",
            caller.display()
        );
        for path in files {
            let mut params = refire_fixture_params(&rt, source, true);
            params["draft"] = json!(path);
            let error = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .expect_err("an edited draft cannot read outside the project");
            assert_eq!(error.code, "draft_invalid", "{}", error.message);
            assert!(
                error.message.lines().any(|line| line == expected),
                "{}",
                error.message
            );
        }
        assert_eq!(consult_count(&rt), before);
    }

    #[tokio::test]
    async fn edited_draft_rounds_zero_refire_mints_exact_section_bytes() {
        let (rt, source, draft, edited) = edited_draft_park_fixture().await;
        let mut params = refire_fixture_params(&rt, source, true);
        params["draft"] = json!(draft);
        let receipt = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        drive_mint_only_merge(&rt, id).await;
        drive_mint_only_merge(&rt, id).await;
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let document: SpecDocument = serde_json::from_str(&campaign.spec_document_json).unwrap();
        for (section, expected) in &edited {
            assert_eq!(
                document.sections.get(section),
                Some(expected),
                "edited draft section {section} must be applied verbatim"
            );
        }
        assert!(
            !rt.store
                .get_consult_snapshot(id)
                .unwrap()
                .unwrap()
                .attempts
                .iter()
                .any(|a| a.subject_key == SPEC_RULING_APPLICATION_SUBJECT),
            "edited sections must not need a model application pass"
        );
        let attempt = mint_only_generation_attempts(&rt, id)
            .pop()
            .expect("mint-only slice planning starts");
        let prompt = frozen_payload(&rt, &attempt)["prompt"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(prompt.contains("src/only.rs"));
        assert!(!prompt.contains("src/**"));
        let sent = acknowledge_send(&rt, &attempt, now_ms());
        assert!(rt.campaign.harvest_spec_mint_only_aggregator(
            rt.campaign_ports(),
            &sent,
            Some(&json!({"slice_plan": owner_candidate_plan()}).to_string()),
            now_ms()
        ));
        for drive in 0..3 {
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(match drive {
                0 => rt
                    .campaign
                    .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                1 => rt
                    .campaign
                    .spec_drive_mint_pending_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                _ => rt
                    .campaign
                    .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
            });
        }
        assert!(!rt.store.list_campaign_items(id).unwrap().is_empty());
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        let minted: SpecDocument = serde_json::from_str(&campaign.spec_document_json).unwrap();
        for (section, expected) in edited {
            assert_eq!(minted.sections[&section], expected);
        }
        assert_eq!(campaign.spec_rounds_used, 0);
        assert!(rt.store.list_spec_rounds(id).unwrap().is_empty());
        assert!(rt.store.list_panel_rounds(id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn edited_draft_refire_refuses_missing_stored_sections_before_launch() {
        let (rt, source, draft, _) = edited_draft_park_fixture().await;
        std::fs::write(
            &draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let mut params = refire_fixture_params(&rt, source, true);
        params["draft"] = json!(draft);
        let before = rt.store.list_spec_decisions(source).unwrap().len();
        let error = rt
            .campaign
            .athena_consult_op(rt.owned_campaign_ports(), params)
            .await
            .unwrap_err();
        assert_eq!(error.code, "spec_refire_draft_sections_missing");
        assert!(error.message.contains("design"), "{}", error.message);
        assert!(rt
            .store
            .live_spec_refire_successor(source)
            .unwrap()
            .is_none());
        assert_eq!(rt.store.list_spec_decisions(source).unwrap().len(), before);
    }

    #[tokio::test]
    async fn failed_campaign_without_fold_refuses_with_a_fresh_draft_call() {
        let rt = runtime();
        let id = "ct_failed_without_fold";
        create_test_campaign(&rt, id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET phase='failed',spec_document_json='{\"schema\":1,\"sections\":{}}' WHERE campaign_id=?1", [id]).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',phase='failed',terminal_reason='spec_panel_exhausted' WHERE consult_id=?1", [id]).unwrap();
        drop(conn);
        let before = consult_count(&rt);
        for mint_only in [true, false] {
            let error = rt
                .campaign
                .athena_consult_op(
                    rt.owned_campaign_ports(),
                    refire_fixture_params(&rt, id, mint_only),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, "spec_refire_requires_folded_spec");
            assert!(error
                .message
                .contains("no folded spec document (zero sections)"));
            assert!(error
                .message
                .contains("work(action=\"spec\", draft=\"<absolute path to the draft>\")"));
            assert!(error.message.contains("do not pass this campaign as id"));
            assert!(!error.message.contains("owner decision"));
        }
        assert_eq!(consult_count(&rt), before);
        assert!(rt.store.list_spec_decisions(id).unwrap().is_empty());
        assert!(!rt
            .core_ctx
            .project_root
            .join(".cortexkit/prefrontal/drafts")
            .exists());
        let draft = rt.core_ctx.project_root.join("repaired-draft.md");
        std::fs::write(
            &draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let mut fresh = refire_fixture_params(&rt, id, false);
        for key in ["refire", "mode", "roundsCap"] {
            fresh.as_object_mut().unwrap().remove(key);
        }
        fresh["prompt"] = json!(format!("draft: {}", draft.display()));
        fresh["requestedKind"] = json!("spec");
        rt.campaign
            .athena_consult_op(rt.owned_campaign_ports(), fresh)
            .await
            .expect("the named fresh-draft remedy must be admissible");
    }

    /// A campaign whose first round never ran (routing refused its seating, or it
    /// was canceled first) has no aggregator attempt anywhere in its lineage. A
    /// rounds: 0 refire of it still mints: its first leg selects the aggregator
    /// route the way round 0 would (the panel selection's first seat), records
    /// it on the leg's attempt, and later legs and later refires reuse it.
    #[tokio::test]
    async fn mint_only_lineage_without_aggregator_route_selects_and_freezes_one() {
        let recorder = Arc::new(
            crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder::default(),
        );
        let rt = crate::manager_runtime::tests::runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (rt, source_id, cancelled_id) =
            canceled_refire_fixture_on(rt, false, false, false).await;
        assert_eq!(
            rt.campaign
                .spec_mint_only_source_route(rt.campaign_ports(), &cancelled_id)
                .unwrap(),
            None
        );
        assert_eq!(
            rt.campaign
                .spec_mint_only_source_route(rt.campaign_ports(), &source_id)
                .unwrap(),
            None
        );
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &cancelled_id, true),
            )
            .await
            .expect(
                "a lineage without a frozen aggregator route is admitted for a rounds: 0 refire",
            );
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![
                    PanelMember {
                        seat_variant: None,
                        context_window: None,
                        route_key: "fresh-provider/first-seat".to_string(),
                        prompt_params: json!({"variant": "low"}),
                        family: None,
                        temperature: None,
                        max_output_tokens: None,
                    },
                    PanelMember {
                        seat_variant: None,
                        context_window: None,
                        route_key: "fresh-provider/second-seat".to_string(),
                        prompt_params: json!({}),
                        family: None,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ],
                runner_up: Vec::new(),
                shortfall: None,
                policy: Some(json!({"pins": {"synthesizer": null}})),
                decision_id: "decision-mint-only-aggregator".to_string(),
            }));
        let panel_calls_before = recorder.panel_select_calls.lock().unwrap().len();
        drive_mint_only_merge(&rt, id).await;
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap().len(),
            panel_calls_before + 1,
            "the first leg asks routing once, with the round-0 panel request"
        );
        assert_eq!(
            recorder
                .panel_select_calls
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .task_id,
            id
        );
        let attempt = mint_only_generation_attempts(&rt, id)
            .pop()
            .expect("the freshly selected route prepares generation");
        assert_eq!(
            frozen_attempt_route_key(&attempt).as_deref(),
            Some("fresh-provider/first-seat")
        );
        assert_eq!(frozen_payload(&rt, &attempt)["model"]["variant"], "low");
        assert!(
            rt.store.list_panel_rounds(id).unwrap().is_empty(),
            "a mint-only refire records no panel round"
        );
        // Later legs reuse the frozen route without asking routing to choose again.
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .spec_mint_only_route(rt.campaign_ports(), &snapshot)
                .await
                .unwrap()
                .0,
            "fresh-provider/first-seat"
        );
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap().len(),
            panel_calls_before + 1
        );
        // The route is now frozen in the lineage for any later mint-only refire.
        assert_eq!(
            rt.campaign
                .spec_mint_only_source_route(rt.campaign_ports(), id)
                .unwrap()
                .map(|route| route.0)
                .as_deref(),
            Some("fresh-provider/first-seat")
        );
        let attempt = acknowledge_send(&rt, &attempt, now_ms());
        assert!(rt.campaign.harvest_spec_mint_only_aggregator(
            rt.campaign_ports(),
            &attempt,
            Some(&json!({"slice_plan": owner_candidate_plan()}).to_string()),
            now_ms()
        ));
        for drive in 0..3 {
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert!(match drive {
                0 => rt
                    .campaign
                    .spec_drive_synthesize_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                1 => rt
                    .campaign
                    .spec_drive_mint_pending_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                _ => rt
                    .campaign
                    .spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
            });
        }
        assert!(!rt.store.list_campaign_items(id).unwrap().is_empty());
        assert_eq!(
            rt.store.get_campaign(id).unwrap().unwrap().spec_rounds_used,
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_full_mint_only_refire_waits_for_an_aggregator_seat() {
        use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
        use crate::routing_cooldown::concurrency_full_tests as sample;
        use crate::runtime_tests::consult_worktree::consult::{
            pause_consult_routing_clock, FakeRouteCooldownRecorder,
        };
        use std::sync::atomic::Ordering;

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (mut rt, _, cancelled_id) = canceled_refire_fixture_on(rt, false, false, false).await;
        let (now, clock) = pause_consult_routing_clock(&mut rt);
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &cancelled_id, true),
            )
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let reset = now + 90_000;
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![],
                runner_up: vec![],
                policy: None,
                decision_id: "busy-aggregator-panel".into(),
                shortfall: Some(sample::panel_reply_shortfall_resetting_at(
                    "panel-all-full",
                    reset,
                )),
            }));
        let before = recorder.panel_select_calls.lock().unwrap().len();
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let wait = crate::routing_wait::RoutingWait::from_error_json(
            rt.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert_eq!(wait.reason, "concurrency_full");
        assert_eq!(wait.retry_at, reset);
        assert!(mint_only_generation_attempts(&rt, id).is_empty());
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap().len(),
            before + 1
        );
        clock.store(reset - 1, Ordering::SeqCst);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap().len(),
            before + 1
        );
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![PanelMember {
                    seat_variant: None,
                    context_window: None,
                    route_key: "fresh-provider/first-seat".into(),
                    prompt_params: json!({}),
                    family: None,
                    temperature: None,
                    max_output_tokens: None,
                }],
                runner_up: vec![],
                shortfall: None,
                policy: None,
                decision_id: "clear-aggregator-panel".into(),
            }));
        clock.store(reset, Ordering::SeqCst);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap().len(),
            before + 2
        );
        assert_eq!(mint_only_generation_attempts(&rt, id).len(), 1);
    }

    /// The synthesizer pin routing returns with the selection governs the freshly
    /// selected aggregator, as it governs a first fire's aggregator, and routing
    /// admits it as a pin.
    #[tokio::test]
    async fn mint_only_fresh_aggregator_route_follows_the_synthesizer_pin() {
        let recorder = Arc::new(
            crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder::default(),
        );
        let rt = crate::manager_runtime::tests::runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (rt, _, cancelled_id) = canceled_refire_fixture_on(rt, false, false, false).await;
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &cancelled_id, true),
            )
            .await
            .unwrap();
        let id = receipt["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt
            .campaign
            .drive_campaign_gather(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(
            crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![PanelMember {
                    seat_variant: None,
                    context_window: None,
                    route_key: "fresh-provider/first-seat".to_string(),
                    prompt_params: json!({}),
                    family: None,
                    temperature: None,
                    max_output_tokens: None,
                }],
                runner_up: Vec::new(),
                shortfall: None,
                policy: Some(
                    json!({"pins": {"synthesizer": {"model": "pin-provider/pinned", "variant": "max"}}}),
                ),
                decision_id: "decision-mint-only-pinned".to_string(),
            },
        ));
        drive_mint_only_merge(&rt, id).await;
        let attempt = mint_only_generation_attempts(&rt, id)
            .pop()
            .expect("the pinned route prepares generation");
        assert_eq!(
            frozen_attempt_route_key(&attempt).as_deref(),
            Some("pin-provider/pinned")
        );
        assert_eq!(frozen_payload(&rt, &attempt)["model"]["variant"], "max");
        let pin_calls = recorder.pin_select_calls.lock().unwrap();
        let admitted = pin_calls.last().expect("routing admits the pin");
        assert_eq!(
            admitted.pin,
            Some(json!({"model": "pin-provider/pinned", "variant": "max"}))
        );
        assert_eq!(admitted.pin_fallback, None);
    }

    #[tokio::test]
    async fn cancelled_successor_that_opened_a_panel_round_keeps_supersession() {
        let (rt, source_id, cancelled_id) = canceled_refire_fixture(true, true, false).await;
        assert_eq!(
            rt.store
                .spec_refire_superseding_successor(&source_id)
                .unwrap()
                .as_deref(),
            Some(cancelled_id.as_str())
        );
        let error = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, &source_id, true),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "spec_refire_source_not_terminal");
        assert!(error
            .message
            .contains(&format!("superseded by {cancelled_id}")));
    }

    #[tokio::test]
    async fn refire_repairs_legacy_pre_round_cancel_supersession_and_records_why() {
        let (rt, original_id, _) = canceled_refire_fixture(true, false, false).await;
        let source_id = "ct_legacy_superseded_source";
        let successor_id = "ct_legacy_canceled_successor";
        let original = rt.store.get_campaign(&original_id).unwrap().unwrap();
        create_test_campaign(&rt, source_id, now_ms());
        create_test_campaign(&rt, successor_id, now_ms());
        seed_frozen_spec_aggregator(&rt, source_id);
        rt.campaign
            .record_spec_mint_only_fire_decision(
                rt.campaign_ports(),
                source_id,
                &original_id,
                None,
                rt.store.get_consult(source_id).unwrap().unwrap().created_at,
            )
            .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for (id, phase) in [(source_id, "superseded"), (successor_id, "failed")] {
            conn.execute(
                "UPDATE consult SET consult_kind='spec',phase=?2,round=-1 WHERE consult_id=?1",
                rusqlite::params![id, phase],
            )
            .unwrap();
            conn.execute("UPDATE campaign SET phase=?2,round_cursor=-1,spec_document_json=?3,spec_draft_path=?4 WHERE campaign_id=?1", rusqlite::params![id, phase, original.spec_document_json, original.spec_draft_path]).unwrap();
        }
        conn.execute(
            "UPDATE campaign SET terminal_outcome=?2 WHERE campaign_id=?1",
            rusqlite::params![source_id, format!("superseded by {successor_id}")],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET terminal_outcome='canceled',refired_from=?2 WHERE campaign_id=?1",
            rusqlite::params![successor_id, source_id],
        )
        .unwrap();
        let receipt = rt
            .campaign
            .athena_consult_op(
                rt.owned_campaign_ports(),
                refire_fixture_params(&rt, source_id, true),
            )
            .await
            .unwrap();
        assert!(receipt["consultId"].is_string());
        assert!(rt
            .store
            .list_spec_decisions(&source_id)
            .unwrap()
            .iter()
            .any(|event| event.trigger.as_deref() == Some("spec_refire_supersession_released")));
    }

    #[tokio::test]
    async fn superseded_refire_refusal_names_successor_and_refire_path() {
        let rt = runtime();
        let source_id = "ct_superseded_refire_refusal";
        let successor_id = "ct_cancelled_successor";
        create_test_campaign(&rt, source_id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='superseded' WHERE consult_id=?1",
            [source_id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase='superseded',terminal_outcome=?2 WHERE campaign_id=?1",
            rusqlite::params![source_id, format!("superseded by {successor_id}")],
        )
        .unwrap();
        drop(conn);
        for mode in ["normal", "mint_only"] {
            let mut params = json!({ "prompt": "", "callerKind": "primary", "callerProviderId": "provider", "callerDirectory": rt.core_ctx.project_root,  "availableModels": ["mock/model"], "refire": source_id});
            if mode == "mint_only" {
                params["mode"] = json!(mode);
            }
            let error = rt
                .campaign
                .athena_consult_op(rt.owned_campaign_ports(), params)
                .await
                .unwrap_err();
            assert_eq!(error.code, "spec_refire_source_not_terminal");
            assert!(error
                .message
                .contains(&format!("superseded by {successor_id}")));
            assert!(error.message.contains(&format!("refire {successor_id}")));
        }
    }

    #[tokio::test]
    async fn owner_ruling_row_persists_round_and_resolved_section_citations() {
        let runtime = runtime();
        let campaign_id = "ct_owner_ruling_citations";
        let now = now_ms();
        let answer = "3. (park for chair rulings). RULING 80 (constraints): Rewrite constraints so the retry limit is five attempts.";
        seed_prefixed_owner_answer(&runtime, campaign_id, answer, now);
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id=?2",
                rusqlite::params![
                    json!({
                        "schema": 1,
                        "sections": {"constraints": "The retry limit remains three attempts."},
                        "validation_notes": []
                    })
                    .to_string(),
                    campaign_id
                ],
            )
            .unwrap();
        drop(connection);
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );
        let decision = runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(decision.round_index, 5);
        assert_eq!(decision.section_citations_json, "[\"constraints\"]");
        let campaign = runtime.store.get_campaign(campaign_id).unwrap().unwrap();
        let rulings = campaign_normative_rulings(&campaign, &[decision]).unwrap();
        assert_eq!(rulings.len(), 1);
        assert_eq!(
            normative_ruling_ticketed_sections(
                &rulings,
                &BTreeMap::from([(
                    "constraints".to_string(),
                    "The retry limit remains three attempts.".to_string(),
                )]),
            ),
            BTreeSet::from(["constraints".to_string()])
        );
    }

    #[test]
    fn numbered_owner_ruling_chunks_preserve_prose_before_the_first_marker() {
        let text = "Rulings follow; preserve the reason these directions are binding.\n\nRULING 1: Keep the original contract. See ruling 9: it gives the reason.\n\nRULING 2: Record the exception.";

        assert_eq!(
            numbered_owner_ruling_chunks(text),
            vec![
                (
                    "ruling-1".to_string(),
                    "Rulings follow; preserve the reason these directions are binding.\n\nRULING 1: Keep the original contract. See ruling 9: it gives the reason.".to_string(),
                ),
                (
                    "ruling-2".to_string(),
                    "RULING 2: Record the exception.".to_string(),
                ),
            ],
        );
        let ordinary =
            "Gather the facts in ruling 9: the check is still pending.\n1. Read the source.";
        assert_eq!(inline_rulings_from_answer_text(ordinary), None);
        assert_eq!(
            numbered_owner_ruling_chunks(ordinary),
            vec![("owner-ruling".into(), ordinary.into())]
        );
    }

    const GUIDED_CONTINUE_ANSWER: &str = "continue 2 more rounds.  Owner direction for this round: constraints must add a double-booking guard, and consumes must be proven by four tests.";
    const GUIDED_CONTINUE_GUIDANCE: &str = "Owner direction for this round: constraints must add a double-booking guard, and consumes must be proven by four tests.";

    /// Seed a parked round-5 campaign whose fold has a `constraints` section, answer
    /// its owner-loop ask with `answer`, and drive the answer through the parked seam.
    async fn drive_owner_loop_answer(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        answer: &str,
    ) -> OwnerLoopParkDrive {
        seed_prefixed_owner_answer(runtime, campaign_id, answer, now_ms());
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id=?2",
                rusqlite::params![
                    json!({
                        "schema": 1,
                        "sections": {"constraints": "Exposure is decided per request."},
                        "validation_notes": []
                    })
                    .to_string(),
                    campaign_id
                ],
            )
            .unwrap();
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();
        runtime
            .campaign
            .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
            .await
            .unwrap()
    }

    fn owner_guidance_rows(runtime: &ManagerRuntime, campaign_id: &str) -> Vec<SpecDecisionRecord> {
        runtime
            .store
            .list_spec_decisions(campaign_id)
            .unwrap()
            .into_iter()
            .filter(is_owner_guidance_ruling)
            .collect()
    }

    /// Text after the option of a continue answer is owner guidance: it is recorded
    /// as a ruling, the next round's merge is told to fold it and say what it did,
    /// and the round report lists that disposition.
    #[tokio::test]
    async fn continue_answer_guidance_reaches_the_next_merge_and_its_report() {
        let runtime = runtime();
        let campaign_id = "ct_owner_guidance_continue";
        let tail = " Check the read and write results independently.".repeat(10);
        let answer = format!("{GUIDED_CONTINUE_ANSWER}{tail}");
        let expected_guidance = format!("{GUIDED_CONTINUE_GUIDANCE}{tail}");
        assert_eq!(
            drive_owner_loop_answer(&runtime, campaign_id, &answer).await,
            OwnerLoopParkDrive::Resume
        );
        let guidance = owner_guidance_rows(&runtime, campaign_id);
        assert_eq!(guidance.len(), 1, "one guidance ruling: {guidance:?}");
        assert_eq!(guidance[0].payload_text, expected_guidance);
        assert_eq!(guidance[0].round_index, 5);
        assert_eq!(guidance[0].section_citations_json, "[\"constraints\"]");
        let decisions = runtime.store.list_spec_decisions(campaign_id).unwrap();
        let campaign = runtime.store.get_campaign(campaign_id).unwrap().unwrap();
        let rulings = campaign_normative_rulings(&campaign, &decisions).unwrap();
        let ruling_id = format!("owner-r5-s{}-guidance", guidance[0].seq);
        let ruling = rulings
            .iter()
            .find(|ruling| ruling.id == ruling_id)
            .expect("the guidance is a normative ruling");
        assert_eq!(ruling.answer, expected_guidance);
        assert_eq!(
            ruling.cited_sections,
            Some(BTreeSet::from(["constraints".to_string()]))
        );

        // The round-6 merge prompt carries the ruling and the instruction to dispose it.
        let merge_id = "ct_owner_guidance_merge";
        crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::seed_spec_aggregator_merge(
            &runtime,
            merge_id,
            now_ms(),
        );
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id=?2",
                rusqlite::params![campaign.spec_document_json, merge_id],
            )
            .unwrap();
        let mut snapshot = runtime
            .store
            .get_consult_snapshot(merge_id)
            .unwrap()
            .unwrap();
        snapshot.consult.round = 6;
        let merge_campaign = runtime.store.get_campaign(merge_id).unwrap().unwrap();
        let prompt =
            spec_aggregator_prompt(&snapshot, &merge_campaign, &decisions, &[], None, &[]).unwrap();
        let block = prompt
            .split_once("OWNER GUIDANCE THIS ROUND")
            .map(|(_, block)| block)
            .expect("the merge is told to apply owner guidance");
        assert!(block.contains(&format!("- {ruling_id}")), "{block}");
        assert!(block.contains("ruling_dispositions"), "{block}");
        assert!(prompt.contains("double-booking guard"), "{prompt}");

        // The merge's disposition lands in the round report and the round ledger.
        let reply: SpecAggregatorReply = serde_json::from_value(json!({
            "findings": [],
            "revised_sections": ["constraints"],
            "ruling_dispositions": {
                ruling_id.clone(): "applied: constraints now requires the double-booking guard"
            },
            "summary": "Folded the owner guidance."
        }))
        .unwrap();
        let rulings = campaign_normative_rulings(&merge_campaign, &decisions).unwrap();
        let entries = owner_guidance_dispositions(&rulings, 6, &reply);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].status, "applied");
        let report = render_owner_guidance_report(&entries);
        assert!(
            report.starts_with("## Owner guidance applied this round"),
            "{report}"
        );
        assert!(report.contains(&ruling_id), "{report}");
        assert!(
            report.contains("APPLIED - applied: constraints now requires the double-booking guard"),
            "{report}"
        );
        assert!(report.contains(&expected_guidance), "{report}");

        let silent: SpecAggregatorReply = serde_json::from_value(json!({
            "findings": [],
            "revised_sections": [],
            "summary": "No change."
        }))
        .unwrap();
        let silent_entries = owner_guidance_dispositions(&rulings, 6, &silent);
        let silent_report = render_owner_guidance_report(&silent_entries);
        assert!(
            silent_report.contains("NO DISPOSITION - the merge did not say what it did"),
            "{silent_report}"
        );
        assert!(
            owner_guidance_dispositions(&rulings, 7, &reply).is_empty(),
            "guidance is handed only to the merge of the round after the answer"
        );
        let ledger = render_spec_round_ledger(
            &SpecRoundRecord {
                campaign_id: merge_id.to_string(),
                round: 6,
                finding_counts_json: json!({"blocking": 0}).to_string(),
                findings_json: "[]".to_string(),
                accepted_sections_json: "{}".to_string(),
                validation_json: json!({ OWNER_GUIDANCE_VALIDATION_KEY: entries }).to_string(),
                aggregator_json: "{}".to_string(),
                created_at: 0,
            },
            &["constraints".to_string()],
        );
        assert!(ledger.contains("Owner guidance:"), "{ledger}");
        assert!(ledger.contains(&ruling_id), "{ledger}");
    }

    /// An answer that is only the option label records no ruling and hands the next
    /// merge no owner guidance.
    #[tokio::test]
    async fn label_only_continue_answer_records_no_owner_guidance() {
        let runtime = runtime();
        let campaign_id = "ct_owner_guidance_label_only";
        assert_eq!(
            drive_owner_loop_answer(&runtime, campaign_id, "continue 2 more rounds").await,
            OwnerLoopParkDrive::Resume
        );
        let decisions = runtime.store.list_spec_decisions(campaign_id).unwrap();
        assert!(
            decisions
                .iter()
                .all(|decision| decision.kind != SpecDecisionKind::SuppliedRuling),
            "a label-only answer records no ruling: {decisions:?}"
        );
        let campaign = runtime.store.get_campaign(campaign_id).unwrap().unwrap();
        assert!(campaign_normative_rulings(&campaign, &decisions)
            .unwrap()
            .is_empty());
        for bare in [
            "1",
            "continue",
            "1. continue 2 more rounds.",
            "Continue 2 more rounds, thanks!",
        ] {
            assert_eq!(
                owner_loop_answer_guidance(
                    bare,
                    &owner_loop_ask_options(OwnerLoopAskKind::Convergence, campaign_id, 2)
                ),
                None,
                "{bare:?} carries no guidance"
            );
        }
    }

    /// The reply to an owner-loop answer says where its text went: a ruling for
    /// the next round, nothing (label only), the refire (park), or, for a mint
    /// option, recorded but not applied because minting runs no further merge.
    #[test]
    fn owner_loop_answer_outcome_names_what_happens_to_the_text() {
        let runtime = runtime();
        let campaign_id = "ct_owner_guidance_outcome";
        let ask_id = seed_prefixed_owner_answer(&runtime, campaign_id, "", now_ms());
        let outcome = |answer: &str| {
            owner_loop_answer_outcome(runtime.store.as_ref(), &ask_id, answer)
                .expect("an owner-loop ask has an outcome")
        };
        let guided = outcome(GUIDED_CONTINUE_ANSWER);
        assert!(
            guided.contains("recorded as an owner ruling for round 6"),
            "{guided}"
        );
        let bare = outcome("continue 2 more rounds");
        assert!(bare.contains("no owner ruling is recorded"), "{bare}");
        let minted = outcome("fold and mint as-is. Also add the exposure guard.");
        assert!(
            minted.contains("The answer is recorded; its text is not applied, because minting runs no further merge. To make it bind, park the campaign and refire with it as a ruling"),
            "{minted}"
        );
        assert!(
            minted.contains(&render_spec_refire_command(campaign_id)),
            "{minted}"
        );
        let bare_mint = outcome("fold and mint as-is");
        assert!(
            bare_mint.contains("no owner ruling is recorded"),
            "{bare_mint}"
        );
        assert!(!bare_mint.contains("not applied"), "{bare_mint}");
        let parked = outcome("park for chair rulings. RULING 1: add the guard.");
        assert!(parked.contains("imported as chair rulings"), "{parked}");
        let unparseable = outcome("maybe later");
        assert!(unparseable.contains("will re-ask"), "{unparseable}");
        assert!(owner_loop_answer_outcome(runtime.store.as_ref(), "ask-plain", "yes").is_none());
    }

    #[tokio::test]
    async fn twice_renudged_owner_answer_lands_without_rewriting_the_question() {
        let runtime = runtime();
        let campaign_id = "ct_twice_renudged_owner_answer";
        let now = now_ms();
        runtime
            .store
            .register_inbox_test_head("owner-head", "opencode", "ses_aft_owner")
            .unwrap();
        let ask_id = seed_prefixed_owner_answer(&runtime, campaign_id, "", now);
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                        .unwrap()
                        .execute(
                            "UPDATE ask_requests SET answer = NULL, answered_at = NULL, consumed_at = NULL,
                 delivered_at = NULL, resolution_at = NULL, resolution = NULL WHERE request_id = ?1",
                            rusqlite::params![ask_id],
                        )
                        .unwrap();
        runtime
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: campaign_id.to_string(),
                    parent_session_id: Some("ses_aft_owner".to_string()),
                    agent: Some("explore".to_string()),
                    status_snapshot: "running".to_string(),
                    task_state: Some("running".to_string()),
                    owner_provider_id: Some("prov-renudge".to_string()),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        let original_question = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap()
            .question;
        let first_renudge = now + 20 * 60_000;
        runtime
            .work
            .run_parent_renudge(runtime.work_context().ports, first_renudge)
            .await;
        assert_eq!(
            AskStore::get(runtime.store.as_ref(), &ask_id)
                .unwrap()
                .unwrap()
                .last_renudged_at,
            None
        );
        crate::runtime_tests::lifecycle::task_lifecycle::land_group_b_notice(
            &runtime,
            "parent_question_reminder",
            &ask_id,
            first_renudge,
        );
        assert_eq!(
            AskStore::get(runtime.store.as_ref(), &ask_id)
                .unwrap()
                .unwrap()
                .last_renudged_at,
            Some(first_renudge),
        );
        let second_renudge = first_renudge + 20 * 60_000;
        runtime
            .work
            .run_parent_renudge(runtime.work_context().ports, second_renudge)
            .await;
        crate::runtime_tests::lifecycle::task_lifecycle::land_group_b_notice(
            &runtime,
            "parent_question_reminder",
            &ask_id,
            second_renudge,
        );
        assert_eq!(
            AskStore::get(runtime.store.as_ref(), &ask_id)
                .unwrap()
                .unwrap()
                .last_renudged_at,
            Some(second_renudge),
        );

        let detail = "\nComposition detail keeps counter deferral, class deferral, and account deferral consistent while preserving a_free && b_free, double quotes \"verbatim\", and C:\\tmp\\evidence.".repeat(18);
        let answer = format!(
                        "1\n\nOne more round, scoped as verification, with a stopping rule attached. I will not mint a fold containing a destructive rule.{detail}"
                    );
        assert!(answer.len() > 2_400);
        assert!(matches!(
            runtime
                .store
                .persist_answer_by(&ask_id, &answer, second_renudge + 1, Some("ses_aft_owner"))
                .unwrap(),
            PersistAnswerResult::Ok { .. }
        ));
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();
        let drive = runtime
            .campaign
            .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
            .await
            .unwrap();
        let stored = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap();

        assert_eq!(stored.answer.as_deref(), Some(answer.as_str()));
        assert!(stored.answered_at.is_some());
        assert_eq!(stored.question, original_question);
        assert_eq!(drive, OwnerLoopParkDrive::Resume);
    }

    #[tokio::test]
    async fn malformed_owner_answer_reopens_for_existing_renudge_without_consumption_mutation_proof(
    ) {
        let runtime = runtime();
        let campaign_id = "ct_malformed_owner_answer_drive";
        let now = now_ms();
        let ask_id = seed_prefixed_owner_answer(&runtime, campaign_id, "gibberish", now);
        let original_question = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap()
            .question;
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();

        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );

        let ask = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap();
        assert_eq!(ask.answer, None);
        assert_eq!(ask.answered_at, None);
        assert_eq!(ask.consumed_at, None);
        assert_eq!(ask.question, original_question);
        assert!(runtime
            .store
            .list_pending_owner_loop_asks()
            .unwrap()
            .iter()
            .any(|pending| pending.request_id == ask_id));
        assert!(runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .is_none());
        let rejection = runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::Override)
            .unwrap()
            .expect("malformed owner answer rejection");
        assert_eq!(rejection.trigger.as_deref(), Some("owner_answer_reask"));
        assert!(rejection.payload_text.contains("\"status\":\"REASK\""));
    }

    #[tokio::test]
    async fn expired_silence_default_records_coerced_not_given_owner_answer_mutation_proof() {
        let runtime = runtime();
        let campaign_id = "ct_expired_owner_answer_drive";
        let now = now_ms();
        let ask_id = seed_prefixed_owner_answer(&runtime, campaign_id, "ignored", now);
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE ask_requests SET answer=NULL,answered_at=NULL,
                        silence_policy_json=?2 WHERE request_id=?1",
                rusqlite::params![
                    ask_id,
                    json!({
                        "mode": "veto_window",
                        "waitUntil": now - 1,
                        "effectiveAutonomy": 0.0
                    })
                    .to_string()
                ],
            )
            .unwrap();
        drop(connection);
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .unwrap();

        assert_eq!(
            runtime
                .campaign
                .spec_drive_owner_loop_parked_seam(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap(),
            OwnerLoopParkDrive::Waiting
        );
        let decision = runtime
            .store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .expect("coerced expiry decision");
        assert_eq!(decision.actor, "module");
        assert_eq!(decision.trigger.as_deref(), Some("COERCED:ask_expired"));
        let payload: Value = serde_json::from_str(&decision.payload_text).unwrap();
        assert_eq!(payload["resolution"], "COERCED");
        assert!(payload.get("answer").is_none());
        let ask = AskStore::get(runtime.store.as_ref(), &ask_id)
            .unwrap()
            .unwrap();
        assert!(ask.auto_proceeded_at.is_some());
        assert!(ask.consumed_at.is_none());
    }

    #[test]
    fn escalation_asks_render_without_floor_or_budget_lines() {
        let context = continue_context(&[2]);
        let findings = vec![finding("intent", "One")];
        let ask = render_owner_loop_escalation_ask(
            "ct_owner_loop",
            3,
            &context,
            &findings,
            Some(MechanicalTrigger::RisingTrajectory.name()),
            None,
            Path::new("/tmp/report.md"),
            None,
        );

        assert!(!ask.contains("floor"), "ask: {ask}");
        assert!(!ask.contains("budget"), "ask: {ask}");
        assert!(ask.contains("1. continue 2 more rounds"), "ask: {ask}");
    }

    fn resolved_owner_answer(answer: &str, offered_rounds: u32) -> Result<OwnerLoopAnswer, String> {
        resolve_owner_loop_ask_answer(
            OwnerLoopAskKind::Convergence,
            "ct_owner_loop",
            offered_rounds,
            answer,
        )
    }

    #[test]
    fn owner_loop_prose_does_not_select_an_option() {
        for answer in [
            "Owner rulings for the two open blockers. Fold them in and mint.",
            "RULING on the menu-order question, then fold and mint as-is (option 2) with this ruling integrated.",
            "No new rulings; R1-R4 stand as folded. Two small facts for the mint follow.",
            "Chair rulings R2-R5, normative. One more round to verify the fold, then mint.",
            "Chair rulings, all normative. Fold them and run at most one more round to check they introduce no contradiction.",
            "Don't fold yet; continue 1 more round.",
            "Do not continue. Park for chair rulings.",
            "Do not mint yet; park for chair rulings.",
            "Never mint without chair approval; keep parked.",
            "No mint yet; run one more round.",
            "Run one more round without trying to mint.",
            "Don't mint the rejected plan, but mint this fold.",
            "Chair rulings follow.",
            "Keep parked; ask the chair to mint the revised draft. I’ll continue once the queue clears.",
            "Once the ruling lands, mint. For now, run one more round.",
        ] {
            assert!(resolved_owner_answer(answer, 3).is_err(), "{answer:?}");
        }
        assert_eq!(
            resolved_owner_answer(OWNER_PARK_WITH_REASON_ANSWER, 3),
            Ok(OwnerLoopAnswer::Park)
        );
    }

    #[tokio::test]
    async fn owner_loop_prose_without_a_leading_option_reopens_the_ask() {
        let rt = runtime();
        for (id, answer) in [
            (
                "ct_ambiguous_owner_answer",
                "Either continue one more round or park; chair rulings follow.",
            ),
            ("ct_ambiguous_mint_or_park", "fold and mint, or park"),
        ] {
            assert!(resolved_owner_answer(answer, 3).is_err(), "{answer:?}");
            let ask_id = seed_prefixed_owner_answer(&rt, id, answer, now_ms());
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert_eq!(
                rt.campaign
                    .spec_drive_owner_loop_parked_seam(rt.campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                OwnerLoopParkDrive::Waiting
            );
            let ask = AskStore::get(rt.store.as_ref(), &ask_id).unwrap().unwrap();
            assert!(ask.answer.is_none() && ask.consumed_at.is_none(), "{ask:?}");
            assert!(rt
                .store
                .latest_spec_decision(id, SpecDecisionKind::OwnerAnswer)
                .unwrap()
                .is_none());
        }
        assert!(resolved_owner_answer("Do not mint.", 3).is_err());
        assert!(resolved_owner_answer("No new rulings.", 3).is_err());
    }

    fn fold_budget_answer(answer: &str) -> Result<OwnerLoopAnswer, String> {
        resolve_owner_loop_ask_answer(OwnerLoopAskKind::FoldBudget, "ct_owner_loop", 1, answer)
    }

    #[test]
    fn fold_budget_owner_ask_preserves_numbering_and_adds_consolidating_refire() {
        assert_eq!(
            fold_budget_answer("1. mint over ceiling").unwrap(),
            OwnerLoopAnswer::MintOverCeiling
        );
        assert_eq!(
            fold_budget_answer("2. split the campaign").unwrap(),
            OwnerLoopAnswer::SplitCampaign
        );
        for answer in [
            "3",
            "refire with consolidating rulings",
            "3. refire with consolidating rulings",
            "3. split the campaign",
        ] {
            assert_eq!(
                fold_budget_answer(answer).unwrap(),
                OwnerLoopAnswer::RefireWithConsolidatingRulings
            );
        }
        assert!(fold_budget_answer("please refire with consolidating rulings").is_err());
        assert!(fold_budget_answer("continue one round").is_err());
        assert!(fold_budget_answer("1 mint over ceiling").is_err());
    }

    #[test]
    fn every_owner_loop_ask_label_parses_to_its_own_decision() {
        // The UI submits the clicked label text, so each offered label (bare, with its
        // digit, or in another case) must resolve to exactly that option's decision.
        for kind in [OwnerLoopAskKind::Convergence, OwnerLoopAskKind::FoldBudget] {
            for offered_rounds in [1, 3] {
                let options = owner_loop_ask_options(kind, "ct_owner_loop", offered_rounds);
                assert!(options.len() >= 2, "{kind:?} offers a choice");
                for (index, option) in options.iter().enumerate() {
                    for answer in [
                        option.label.clone(),
                        option.label.to_uppercase(),
                        format!("{}. {}", index + 1, option.label),
                        format!("{}", index + 1),
                    ] {
                        assert_eq!(
                            resolve_owner_loop_ask_answer(
                                kind,
                                "ct_owner_loop",
                                offered_rounds,
                                &answer
                            ),
                            Ok(option.answer.clone()),
                            "{kind:?} answer {answer:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn owner_loop_park_label_wins_without_its_parenthetical_explanation() {
        assert_eq!(
            resolved_owner_answer(
                "PARK FOR CHAIR RULINGS: Fold and mint, or continue one more round.",
                3
            ),
            Ok(OwnerLoopAnswer::Park),
        );
    }

    #[test]
    fn fold_budget_refusal_lists_only_its_own_labels() {
        let reason = fold_budget_answer("continue one round").unwrap_err();
        assert!(reason.contains("\"mint over ceiling\""), "{reason}");
        assert!(reason.contains("\"split the campaign\""), "{reason}");
        assert!(
            !reason.contains("chair rulings"),
            "refusal names another ask's options: {reason}"
        );
        assert!(!reason.contains("accepting the fold"), "{reason}");
        assert!(
            reason.contains("\"refire with consolidating rulings\""),
            "{reason}"
        );
        let out_of_range = fold_budget_answer("4").unwrap_err();
        assert!(
            out_of_range.contains("3. \"refire with consolidating rulings\"")
                && out_of_range.contains("\"split the campaign\""),
            "{out_of_range}"
        );
        assert!(fold_budget_answer(
            "park for chair rulings. The campaign is being split into two new drafts by hand"
        )
        .is_err());
        assert!(fold_budget_answer("please split the campaign").is_err());
        let convergence = resolved_owner_answer("gibberish", 2).unwrap_err();
        assert!(
            convergence.contains("\"fold and mint as-is\""),
            "{convergence}"
        );
        assert!(!convergence.contains("split the campaign"), "{convergence}");
    }

    #[test]
    fn only_the_first_menu_number_selects_a_decision() {
        assert_eq!(
            resolved_owner_answer("1. park", 2),
            Ok(OwnerLoopAnswer::Continue(2))
        );
        assert_eq!(
            resolved_owner_answer("1: 2 fold", 2),
            Ok(OwnerLoopAnswer::Continue(2))
        );
        assert!(resolved_owner_answer("1 park", 2).is_err());
        assert!(resolved_owner_answer("1 2 fold", 2).is_err());
    }

    #[test]
    fn out_of_range_digit_never_falls_through_to_prose_validation_arm_mutation_proof() {
        let reason = resolved_owner_answer("99. fold and mint as-is", 2).unwrap_err();
        assert!(reason.contains("does not start with one of this ask's options"));
        assert!(reason.contains("2. \"fold and mint as-is\""));
    }

    #[test]
    fn fully_unparseable_reasks_instead_of_parking_validation_arm_mutation_proof() {
        // The old contract treated Park as the safest fallback for malformed text.
        // That reasoning remains valid for declared silence, but typed gibberish is an
        // unusable answer and must stay pending rather than impersonate an owner choice.
        let reason = resolved_owner_answer("gibberish", 2).unwrap_err();
        assert!(reason.contains("does not start with one of this ask's options"));
        assert!(reason.contains("1. \"continue 2 more rounds\""));
    }

    #[test]
    fn ask_expiry_parks_for_rulings_and_refire_accepts_only_the_parked_live_campaign() {
        assert_eq!(
            resolved_owner_answer(PREFIXED_CONTINUE_ANSWER, 1).unwrap(),
            OwnerLoopAnswer::Continue(1)
        );
        assert_eq!(
            resolved_owner_answer(PREFIXED_PARK_WITH_RULINGS, 2).unwrap(),
            OwnerLoopAnswer::Park
        );
        assert_eq!(
            resolved_owner_answer("park for chair rulings", 2).unwrap(),
            OwnerLoopAnswer::Park
        );
        let park_payload = json!({
            "decision":"park",
            "resolution":"COERCED",
            "coercion_reason":"ask_expired",
            "expired":true,
        })
        .to_string();
        let park = SpecDecisionRecord {
            campaign_id: "ct_park".to_string(),
            round_index: 2,
            seq: 1,
            kind: SpecDecisionKind::OwnerAnswer,
            edition: prefrontal_core_store::spec_decision_edition(
                &park_payload,
                SpecDecisionKind::OwnerAnswer,
                Some(SpecDecisionVerdict::Escalate),
                Some("COERCED:ask_expired"),
                "[]",
            ),
            verdict: Some(SpecDecisionVerdict::Escalate),
            trigger: Some("COERCED:ask_expired".to_string()),
            trajectory_json: "[2,2,2]".to_string(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".to_string(),
            section_citations_json: "[]".to_string(),
            payload_text: park_payload,
            actor: "module".to_string(),
            created_at_ms: 1,
        };
        assert!(spec_refire_source_is_eligible(
            CampaignPhase::Fanout,
            true,
            SpecRefireMode::Full,
            false,
        ));
        assert!(spec_refire_source_is_eligible(
            CampaignPhase::Failed,
            false,
            SpecRefireMode::Full,
            false,
        ));
        let inline_payload = json!({
            "decision": "park",
            "answer": PREFIXED_PARK_WITH_RULINGS,
            "expired": false,
        })
        .to_string();
        let inline_park = SpecDecisionRecord {
            payload_text: inline_payload,
            ..park.clone()
        };
        let rulings = spec_refire_rulings(None, std::slice::from_ref(&inline_park))
            .unwrap()
            .body
            .expect("inline rulings");
        assert!(rulings.contains("Rulings follow"));
        assert!(rulings.contains("RULING 3"));
        assert!(!spec_refire_source_is_eligible(
            CampaignPhase::Fanout,
            false,
            SpecRefireMode::Full,
            false,
        ));
        assert!(spec_refire_source_is_eligible(
            CampaignPhase::Synthesize,
            true,
            SpecRefireMode::Full,
            false,
        ));
        assert!(
            !spec_refire_source_is_eligible(
                CampaignPhase::Synthesize,
                false,
                SpecRefireMode::Full,
                false
            ),
            "a quiet Synthesize phase without a recovery ask is not parked"
        );
        assert!(
            !spec_refire_source_is_eligible(
                CampaignPhase::Fanout,
                true,
                SpecRefireMode::Full,
                true,
            ),
            "a parked marker must not authorize refire while source attempts are still pending"
        );
    }

    #[test]
    fn failed_spec_wake_uses_refire_shape_without_store_internals() {
        let guidance = failed_spec_refire_guidance();
        assert!(
            guidance.contains("work(action=\"spec\", id=\"<campaign>\", prompt=\"<optional inline rulings and front matter>\")")
        );
        assert!(!guidance.contains("store.db"));
        assert!(!guidance.contains("spec_round"));
    }
}

#[tokio::test]
async fn spec_include_intake_reuses_its_first_class_capacity_probe() {
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "spec-intake-capacity-cache");
    let mut params = evidence_test_params(&runtime, &repo, "Review the specification");
    params["evidence"] = json!({"include":["README.md"]});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let mut snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap();
    runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap();
    assert_eq!(routing.panel_select_calls.lock().unwrap().len(), 1);
    assert_eq!(
        routing.panel_select_calls.lock().unwrap()[0].panel_spec["class"],
        "SPEC"
    );
    assert_eq!(
        snapshot.package_ceiling_estimates["SPEC"]
            .ceiling
            .as_ref()
            .unwrap()
            .tokens,
        60_000
    );
}

#[tokio::test]
async fn spec_include_intake_reports_all_oversized_seats_with_bounded_facts() {
    let (runtime, _) = runtime_with_seated_panel(&[
        ("panel/seat-0", Some(480_000)),
        ("panel/seat-1", Some(520_000)),
        ("panel/seat-2", Some(560_000)),
        ("panel/seat-3", Some(600_000)),
    ]);
    let repo = prepare_evidence_test_repo(&runtime, "spec-intake-all-oversized");
    let mut includes = Vec::new();
    for index in 0..26 {
        let path = format!("evidence-{index}.md");
        let bytes = if index == 25 { 68_781 } else { 66_000 };
        std::fs::write(repo.join(&path), vec![b'x'; bytes]).unwrap();
        includes.push(path);
    }
    let mut params = evidence_test_params(&runtime, &repo, "Review the specification");
    params["evidence"] = json!({"include":includes});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let mut snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let mut causes = (0..4).map(|index| json!({
            "model":format!("panel/seat-{index}"), "reason":"package_too_large",
            "detail":{"context_window":480_000 + index * 40_000,"budget_tokens":200_000 + index * 20_000}
        })).collect::<Vec<_>>();
    causes.extend((0..460).map(|index| json!({
            "model":format!("unrelated/model-{index}"),
            "reason":if index < 300 { "unscored_awaiting_placement" } else { "excluded_by_operator" },
            "detail":"This catalog model did not qualify for the panel's candidate pool."
        })));
    causes.push(json!({"model":"unrelated/not-offered","reason":"unavailable"}));
    // The cached packaged estimate seats nobody; the fake router seats models
    // when the intake checks again without the package constraint.
    snapshot.package_ceiling_estimates.insert("SPEC".into(), serde_json::from_value(json!({
            "class":"SPEC","panelWidth":4,"seatedMembers":0,
            "shortfall":{"code":"package_unmeetable","detail":{
                "message":"The evidence package is 572,927 tokens; none of the 4 panel seats can read that much.",
                "package_tokens":572_927,"causes":causes
            }}
        })).unwrap());
    let error = runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_include_exceeds_budget");
    let (headline, facts) = error
        .message
        .split_once(crate::consult::panel_seating::SPEC_PACKAGE_FACTS_MARKER)
        .unwrap();
    assert!(
        !headline.contains("The evidence size is not the cause"),
        "{headline}"
    );
    assert!(!headline.contains("retry time"), "{headline}");
    for number in ["572927", "600000", "260000", "312927"] {
        assert!(headline.contains(number), "missing {number}: {headline}");
    }
    assert!(
        error.message.len() < 4096,
        "refusal has {} bytes",
        error.message.len()
    );
    assert!(!error.message.contains("unrelated/model-"));
    let facts: Value = serde_json::from_str(facts).unwrap();
    assert_eq!(facts["packageTokens"], 572_927);
    let shortfall = &facts["routingRefusals"][0]["shortfall"];
    let seats = shortfall["causes"].as_array().unwrap();
    assert_eq!(seats.len(), 4);
    assert!(seats
        .iter()
        .all(|seat| seat["reason"] == "package_too_large"));
    assert_eq!(
        shortfall["otherModelCounts"],
        json!({
            "unscored_awaiting_placement":300,"excluded_by_operator":160,"unavailable":1
        })
    );
}

#[tokio::test]
async fn spec_include_intake_reports_mixed_size_and_quota_shortfalls() {
    let (runtime, _) = runtime_with_seated_panel(&[("panel/small", Some(128_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "spec-intake-mixed");
    std::fs::write(repo.join("notes.md"), vec![b'x'; 180_000]).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review the specification");
    params["evidence"] = json!({"include":["notes.md"]});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let mut snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let reset = now_ms() + 60_000;
    snapshot.package_ceiling_estimates.insert("SPEC".into(), serde_json::from_value(json!({
            "class":"SPEC","panelWidth":2,"seatedMembers":0,
            "shortfall":{"code":"package_unmeetable","detail":{"causes":[
                {"model":"panel/small","reason":"package_too_large","detail":{"context_window":128_000,"budget_tokens":40_000}},
                {"model":"panel/quota","reason":"quota_exhausted","reset_at_ms":reset},
                {"model":"panel/smaller","reason":"package_too_large","detail":{"context_window":100_000,"budget_tokens":26_000}}
            ]}}
        })).unwrap());
    let error = runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_include_exceeds_budget");
    let (headline, facts) = error
        .message
        .split_once(crate::consult::panel_seating::SPEC_PACKAGE_FACTS_MARKER)
        .unwrap();
    assert!(
        headline.contains("20000") && headline.contains("retry time"),
        "{headline}"
    );
    let facts: Value = serde_json::from_str(facts).unwrap();
    let refusal = &facts["routingRefusals"][0];
    assert_eq!(refusal["retryAtMs"], reset);
    assert_eq!(
        refusal["shortfall"]["causes"][0]["reason"],
        "package_too_large"
    );
    assert_eq!(
        refusal["shortfall"]["causes"][1]["reason"],
        "quota_exhausted"
    );
    assert_eq!(
        refusal["shortfall"]["otherModelCounts"],
        json!({"package_too_large":1})
    );
}

#[tokio::test]
async fn spec_include_intake_zero_capacity_is_not_a_size_refusal() {
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    let reset = now_ms() + 60_000;
    let mut selection = routing.panel_select_result.lock().unwrap();
    let panel = selection.as_mut().unwrap().as_mut().unwrap();
    panel.members.clear();
    // Routing can label the packaged probe this way even if the runner is unavailable.
    let shortfall = json!({"code":"package_unmeetable","detail":{"causes":[
        {"reason":"unavailable","reset_at_ms":reset}
    ]}});
    panel.shortfall = Some(shortfall);
    drop(selection);
    let repo = prepare_evidence_test_repo(&runtime, "spec-intake-zero-capacity");
    let mut params = evidence_test_params(&runtime, &repo, "Review the specification");
    params["evidence"] = json!({"include":["README.md"]});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let mut snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let error = runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap_err();
    assert_eq!(error.code, "spec_panel_capacity_unavailable");
    let (message, facts) = error
        .message
        .split_once(crate::consult::panel_seating::SPEC_PACKAGE_FACTS_MARKER)
        .unwrap();
    assert!(
        message.starts_with("No spec panel can be seated now"),
        "{message}"
    );
    assert!(!message.contains("TODO"));
    let facts: Value = serde_json::from_str(facts).unwrap();
    let refusal = &facts["routingRefusals"][0];
    assert_eq!(refusal["class"], "SPEC");
    assert_eq!(refusal["retryAtMs"], reset);
    assert_eq!(refusal["shortfall"]["code"], "package_unmeetable");
    assert_eq!(
        refusal["shortfall"]["causes"],
        json!([{"reason":"unavailable","retryAtMs":reset}])
    );
    assert_eq!(facts["largestFiles"][0]["path"], "README.md");
    let calls = routing.panel_select_calls.lock().unwrap();
    assert!(calls[0].package_tokens.is_some());
    assert_eq!(calls[1].package_tokens, None);
    assert!(snapshot.package_ceiling_estimates.is_empty());
}

#[tokio::test(start_paused = true)]
async fn concurrency_full_spec_named_file_intake_defers_capacity_to_the_drive() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    let admitted = routing.panel_select_result.lock().unwrap().clone();
    let repo = prepare_evidence_test_repo(&runtime, "spec-intake-capacity-deferred");
    let mut params = evidence_test_params(&runtime, &repo, "Review the specification");
    params["evidence"] = json!({"include":["README.md"]});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let mut snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let reset = now_ms() + 60_000;
    *routing.panel_select_result.lock().unwrap() =
        Some(Err(sample::selection_error_resetting_at(reset)));
    runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap();
    assert!(snapshot.package_ceiling_estimates.is_empty());
    let calls = routing.panel_select_calls.lock().unwrap().len();
    *routing.panel_select_result.lock().unwrap() = admitted;
    runtime
        .campaign
        .enforce_include_intake_ceiling(&params, &mut snapshot, true)
        .await
        .unwrap();
    assert!(routing.panel_select_calls.lock().unwrap().len() > calls);
}

#[test]
fn dispatch_pass_progress_and_refusal_wake_identity() {
    use prefrontal_core::work_graph::types::{
        CampaignDeliveryRejectionOutcome, DispatchIntentState, WorkDispatchIntent,
    };
    let reopened = CampaignDeliveryRejectionOutcome::Reopened {
        item_id: "wi_x".into(),
        next_ordinal: 2,
    };
    assert!(prefrontal_campaign::spec::runtime::rejection_recovery_is_progress(&reopened));
    for steady in [
        CampaignDeliveryRejectionOutcome::AlreadyReopened {
            item_id: "wi_x".into(),
        },
        CampaignDeliveryRejectionOutcome::SliceExhausted {
            item_id: "wi_x".into(),
        },
        CampaignDeliveryRejectionOutcome::NotCampaignDelivery,
    ] {
        assert!(!prefrontal_campaign::spec::runtime::rejection_recovery_is_progress(&steady));
    }

    let intent = |item: &str, campaign: &str| WorkDispatchIntent {
        intent_id: format!("dispatch-{item}-r5-a1"),
        item_id: item.into(),
        campaign_id: campaign.into(),
        campaign_revision: 5,
        ordinal: 1,
        bg_task_id: format!("bg_{item}"),
        launch_payload_json: "{}".into(),
        state: DispatchIntentState::Pending,
        failure_reason: None,
        created_at: 1,
        settled_at: None,
        superseded_at: None,
    };
    let hour = 3_600_000;
    let (id_a, text_a, scoped_a) =
        prefrontal_campaign::spec::runtime::spec_dispatch_refusal_wake_identity(
            &intent("wi_a", "ct_a"),
            "parent_dirty",
            "uncommitted changes",
            "/repo",
            10 * hour + 5,
        );
    let (id_b, text_b, _) = prefrontal_campaign::spec::runtime::spec_dispatch_refusal_wake_identity(
        &intent("wi_b", "ct_b"),
        "parent_dirty",
        "uncommitted changes",
        "/repo",
        10 * hour + 900_000,
    );
    let (id_next_hour, _, _) =
        prefrontal_campaign::spec::runtime::spec_dispatch_refusal_wake_identity(
            &intent("wi_a", "ct_a"),
            "parent_dirty",
            "uncommitted changes",
            "/repo",
            11 * hour,
        );
    let (id_other_repo, _, _) =
        prefrontal_campaign::spec::runtime::spec_dispatch_refusal_wake_identity(
            &intent("wi_a", "ct_a"),
            "parent_dirty",
            "uncommitted changes",
            "/other",
            10 * hour,
        );
    // Two slices, one dirty repository, one hour: one wake with identical bytes.
    assert_eq!(id_a, id_b);
    assert_eq!(text_a, text_b);
    assert!(!scoped_a);
    assert!(!text_a.contains("wi_a"));
    assert_ne!(id_a, id_next_hour);
    assert_ne!(id_a, id_other_repo);

    let (id_slice, text_slice, scoped_slice) =
        prefrontal_campaign::spec::runtime::spec_dispatch_refusal_wake_identity(
            &intent("wi_a", "ct_a"),
            "fence_path_missing",
            "no such path",
            "/repo",
            10 * hour,
        );
    assert!(scoped_slice);
    assert!(id_slice.contains("dispatch-wi_a-r5-a1"));
    assert!(text_slice.contains("`wi_a`") && text_slice.contains("ct_a"));
}

/// A relaunched slice's brief carries every earlier attempt's verdict, oldest
/// first, with its notes and score; an unevaluated attempt contributes nothing,
/// and an item with no evaluated attempt renders no section at all.
#[test]
fn relaunched_slice_brief_carries_prior_attempt_verdicts() {
    use prefrontal_core::manager::task_record::RecordTaskEvaluationInput;
    use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};
    let rt = runtime();
    let item = rt
        .store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "s3-anchored-lane",
        ))
        .unwrap();
    assert_eq!(
        rt.campaign
            .prior_attempt_verdicts_for_brief(rt.campaign_ports(), &item.id),
        ""
    );

    for task_id in ["bg_attempt_one", "bg_attempt_two", "bg_attempt_three"] {
        rt.store
            .record_task(
                &prefrontal_core::manager::task_record::RecordTaskInput {
                    background_task_id: task_id.into(),
                    status_snapshot: "pending".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        rt.store.link_execution(&item.id, task_id).unwrap();
    }
    for (task_id, score, notes) in [
        (
            "bg_attempt_one",
            Some(40),
            Some("  mutants shipped as product config  "),
        ),
        ("bg_attempt_two", None, None),
    ] {
        prefrontal_core::manager::store::ManagerTaskStore::record_evaluation(
            rt.store.as_ref(),
            &RecordTaskEvaluationInput {
                scorer_agent_id: None,
                background_task_id: task_id.to_string(),
                outcome: "reject".to_string(),
                agent: None,
                model_json: None,
                requirement_json: None,
                signals_json: None,
                work_quality: score,
                correctness: None,
                code_quality: None,
                notes: notes.map(str::to_string),
                evaluator_session_id: None,
                created_at: 1,
            },
        )
        .unwrap();
    }
    assert_eq!(
                rt.campaign.prior_attempt_verdicts_for_brief(rt.campaign_ports(), &item.id),
                "\n\nPrior attempts on this slice (what the chair rejected and why; the kept commits are on the earlier task branches):\n- attempt 1 (reject, scored 40): mutants shipped as product config\n- attempt 2 (reject): (no notes recorded)"
            );
}

#[test]
fn spec_draft_sections_keep_subheadings_inside_their_parent_section() {
    let body = "## acceptance_criteria\n\npreamble text\n\n### catalog\n\n- AC-1 first entry\n- AC-2 second entry\n\n#### deep\n\ndeep text\n\n## interfaces\n\nintro sentence\n\n### contract_a\n\nfn a();\n";
    let (sections, dropped) =
        spec_document_sections_from_draft(body, &BTreeMap::new(), "validated intent");
    assert!(dropped.is_empty(), "nothing may drop: {dropped:?}");
    let acceptance = sections
        .get("acceptance_criteria")
        .expect("section present");
    assert!(
        acceptance.contains("### catalog")
            && acceptance.contains("AC-2 second entry")
            && acceptance.contains("#### deep"),
        "a ### subheading must not terminate its ## section: {acceptance:?}"
    );
    let interfaces = sections.get("interfaces").expect("section present");
    assert!(
        interfaces.contains("### contract_a") && interfaces.contains("fn a();"),
        "interfaces lost its subheading body: {interfaces:?}"
    );
    // `#` and known `##` headings stay boundaries: interfaces must not swallow acceptance content.
    assert!(!interfaces.contains("AC-1"));
}

#[test]
fn spec_draft_reconciliation_catches_a_section_ended_early() {
    // The historical defect shape: the splitter believes it finished cleanly, so the
    // dropped-lines refusal has nothing to refuse; only the independent line count
    // notices the loss.
    let body = "## acceptance_criteria\n\npreamble\n\n### catalog\n\n- AC-1\n- AC-2\n";
    let mut mutilated = BTreeMap::new();
    mutilated.insert(
        "acceptance_criteria".to_string(),
        "\npreamble\n".to_string(),
    );
    let error = reconcile_sectioned_content(body, &mutilated)
        .expect_err("a stub section must fail reconciliation");
    assert!(error.contains("lost draft content"), "{error}");
    let (full, dropped) =
        spec_document_sections_from_draft(body, &BTreeMap::new(), "validated intent");
    assert!(dropped.is_empty());
    reconcile_sectioned_content(body, &full).expect("the real split reconciles");
}

#[test]
fn spec_draft_fenced_headings_remain_exact_section_content() {
    for (opening, closing) in [("```rust", "```"), ("  ~~~text", "  ~~~~")] {
        let design = format!("before\n{opening}\n# comment\n## example\ninside\n{closing}\nafter");
        let body = format!("## intent\nreal intent\n## design\n{design}\n## constraints\nbounded\n# appendix\nfrozen text\n");
        let (sections, dropped) =
            spec_document_sections_from_draft(&body, &BTreeMap::new(), "validated intent");
        assert!(dropped.is_empty(), "nothing may drop: {dropped:?}");
        assert_eq!(
            sections,
            BTreeMap::from([
                ("intent".to_string(), "real intent".to_string()),
                ("design".to_string(), design),
                ("constraints".to_string(), "bounded".to_string()),
            ])
        );
    }
}

#[test]
fn spec_draft_reconciliation_counts_fence_contained_headings() {
    for (opening, closing) in [("```rust", "```"), ("~~~text", "~~~")] {
        let body = format!("## design\nbefore\n{opening}\n# comment\n## example\ninside\n{closing}\nafter\n# appendix\nfrozen\n");
        let mutilated = BTreeMap::from([(
            "design".to_string(),
            format!("before\n{opening}\ninside\n{closing}\nafter"),
        )]);
        let error = reconcile_sectioned_content(&body, &mutilated)
            .expect_err("fenced content lost after a # line must fail reconciliation");
        assert!(error.contains("hold 7 non-empty line(s)"), "{error}");
        let full = BTreeMap::from([(
            "design".to_string(),
            format!("before\n{opening}\n# comment\n## example\ninside\n{closing}\nafter"),
        )]);
        reconcile_sectioned_content(&body, &full).expect("exact fenced content reconciles");
    }
}

#[test]
fn spec_draft_fences_close_only_on_a_matching_delimiter() {
    for (opening, false_closes, closing) in [
        ("````rust", "```\n~~~~\n```` trailing", "`````"),
        ("~~~~text", "~~~\n````\n~~~~ trailing", "~~~~~"),
    ] {
        let design = format!("{opening}\n{false_closes}\n# code\n## also_code\n{closing}");
        let body =
            format!("## intent\nreal intent\n## design\n{design}\n## constraints\nbounded\n");
        let (sections, dropped) =
            spec_document_sections_from_draft(&body, &BTreeMap::new(), "validated intent");
        assert!(dropped.is_empty());
        assert_eq!(sections.get("design"), Some(&design));
        assert_eq!(sections.len(), 3);
        reconcile_sectioned_content(&body, &sections).expect("matching fences reconcile");
    }

    // An unclosed fence lasts to the end of the document, including apparent headings.
    let body = "## intent\nreal intent\n## design\n~~~\n# code\n## code_section\nremaining\n";
    let (sections, dropped) =
        spec_document_sections_from_draft(body, &BTreeMap::new(), "validated intent");
    assert!(dropped.is_empty());
    assert_eq!(
        sections.get("design").map(String::as_str),
        Some("~~~\n# code\n## code_section\nremaining")
    );
    assert_eq!(sections.len(), 2);
    reconcile_sectioned_content(body, &sections).expect("unclosed fence reconciles");
}

#[test]
fn duplicate_section_headings_merge_instead_of_overwriting() {
    // Distinct headings can normalize to one name: a refire-of-refire
    // re-emits the fold's "## chair_rulings__refire_" section and appends a
    // fresh "## chair rulings (refire)" - both normalize identically, and
    // last-wins overwrote the earlier region. The reconciliation backstop
    // then refused the assembled draft for a loss the author never made.
    // Merge collided regions instead of overwriting either one.
    let body = "## intent\n\nreal intent\n\n## chair_rulings__refire_\nolder ruling line\n\n## chair rulings (refire)\n\nnewer ruling line\n";
    let (sections, dropped) =
        spec_document_sections_from_draft(body, &BTreeMap::new(), "validated intent");
    assert!(dropped.is_empty(), "nothing may drop: {dropped:?}");
    let merged = sections
        .get("chair_rulings__refire_")
        .expect("collided section present");
    assert!(
        merged.contains("older ruling line") && merged.contains("newer ruling line"),
        "both regions must survive the collision: {merged:?}"
    );
    let older = merged.find("older ruling line").unwrap();
    let newer = merged.find("newer ruling line").unwrap();
    assert!(older < newer, "newest rulings read last (they override)");
    reconcile_sectioned_content(body, &sections).expect("merged split must reconcile without loss");
}

#[test]
fn whitespace_prefixed_section_heading_still_opens_its_section() {
    // Custom source sections are explicitly known to the splitter. The boundary
    // predicate trims leading whitespace and accepts any whitespace after the
    // hashes; name extraction previously demanded a byte-exact "## " prefix,
    // so "  ## x" and "##\tx" flushed the prior section, opened nothing, and
    // their whole region vanished without even a dropped-lines record.
    let body = "## intent\n\nreal intent\n\n  ## indented_heading\nindented body\n\n##\ttabbed_heading\ntabbed body\n";
    let known = spec_draft_known_section_names(["indented_heading", "tabbed_heading"]);
    let (sections, dropped) = spec_document_sections_from_draft_with_known_sections(
        body,
        &BTreeMap::new(),
        "validated intent",
        &known,
    );
    assert!(dropped.is_empty(), "nothing may drop: {dropped:?}");
    assert_eq!(
        sections.get("indented_heading").map(|text| text.trim()),
        Some("indented body")
    );
    assert_eq!(
        sections.get("tabbed_heading").map(|text| text.trim()),
        Some("tabbed body")
    );
    reconcile_sectioned_content_with_known_sections(body, &sections, &known)
        .expect("whitespace headings must reconcile without loss");
}

#[test]
fn spec_draft_splitter_reports_content_it_cannot_place() {
    // A `##` heading whose name normalizes to nothing opens no section, so its body
    // would silently vanish from the reviewed document. A `#` appendix stays a
    // deliberate exclusion (appendix_is_not_added_to_prior_section) and must not
    // trip the alarm.
    let body =
        "## intent\n\nreal intent\n\n## ???\n\norphaned prose\n\n# appendix\n\nfrozen text\n";
    let (sections, dropped) =
        spec_document_sections_from_draft(body, &BTreeMap::new(), "validated intent");
    assert_eq!(
        sections.get("intent").map(String::as_str),
        Some("\nreal intent\n")
    );
    assert_eq!(dropped, vec!["orphaned prose".to_string()]);
}

#[test]
fn prose_fractions_are_not_path_citations() {
    // Prose fractions are not path citations: requiring a known root segment
    // or source extension keeps ordinary English from refusing a converged
    // spec at mint. Reverting to bare contains('/') makes this test fail.
    let spec_text = "The menu weighs sweet/sour and provisional/pending \
            dishes, start/wait ordering, 120/R42 portions, Large-Size-2/small-oven \
            handoff and boil/simmer steps. Real work lives in \
            crates/prefrontal-core-module/src/manager_runtime.rs, src/tools/board/tools.ts \
            and scripts/surface-parity.py.";
    let citations = folded_spec_path_citations(spec_text).expect("concrete paths extract");
    assert_eq!(
        citations,
        [
            "crates/prefrontal-core-module/src/manager_runtime.rs",
            "src/tools/board/tools.ts",
            "scripts/surface-parity.py",
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<BTreeSet<_>>(),
        "prose fractions leaked into the citation set: {citations:?}"
    );
}

/// The second half of the same loop: a mint refusal echoed `crates/**`, the
/// owner pasted that spelling into a ruling, and the extractor reduced it to
/// the directory `crates/` - a token that sits above every fence under it, so
/// the overlap gate was deciding on the pipeline's own output. A wildcard
/// citation is now refused by name instead of widened.
#[test]
fn wildcard_derived_directory_citation_is_refused_by_name() {
    let refusal = folded_spec_path_citations(
        "R3 Every slice fences crates/** so the split stays inside the workspace.",
    )
    .expect_err("a wildcard citation cannot be resolved to a file");
    assert!(
        refusal.starts_with("citation_is_directory refusal:"),
        "{refusal}"
    );
    assert!(
        refusal.contains("\"crates/**\""),
        "the refusal must name the token the author wrote: {refusal}"
    );

    // Control: the concrete form of the same ruling extracts as before, and an
    // emphasised path keeps its filename rather than reading as a glob.
    let citations = folded_spec_path_citations(
            "R3 Every slice fences crates/prefrontal-core/src/campaign/spec.rs and **crates/prefrontal-core-module/src/spec/runtime.rs**.",
        )
        .expect("concrete citations extract");
    assert_eq!(
        citations,
        [
            "crates/prefrontal-core-module/src/spec/runtime.rs",
            "crates/prefrontal-core/src/campaign/spec.rs",
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<BTreeSet<_>>(),
        "{citations:?}"
    );
}

#[test]
fn wildcard_refusal_reports_all_sections_and_exact_text() {
    let refusal = folded_spec_path_citations("## design\nCite .github/workflows/* and src/**.\n## tests\nCite scripts/*.mjs and crates/*/src/**.").unwrap_err();
    for expected in [
        "design",
        "tests",
        ".github/workflows/*",
        "src/**",
        "scripts/*.mjs",
        "crates/*/src/**",
    ] {
        assert!(refusal.contains(expected), "missing {expected}: {refusal}");
    }
}

#[test]
fn paired_reads_sentence_glob_matches_its_directory_fence() {
    let spec = format!("## acceptance_sketch\n{PAIRED_READS_ACCEPTANCE}");
    let refusal = folded_spec_path_citations(&spec).unwrap_err();
    assert!(
        refusal.contains("section \"acceptance_sketch\": \"src/screen_tests/paired_reads/*\""),
        "the citation must not include the sentence's period: {refusal}"
    );
    let directories = BTreeSet::from(["src/screen_tests/paired_reads/".to_string()]);
    assert_eq!(
        folded_spec_path_citations_with_directory_fences(&spec, &directories).unwrap(),
        directories,
    );

    let repo = prefrontal_test_support::ScratchDir::new("paired-reads-citation");
    for fence in [
        "src/screen_tests/paired_reads/**",
        "src/screen_tests/paired_reads/",
    ] {
        let plan: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
            "id": "paired-reads", "acceptance_criteria": ["Cover paired reads"],
            "dependencies": [], "file_fence": [fence]
        }]}))
        .unwrap();
        assert_eq!(
            mint_fence_citation_overlap_refusal(&plan, &spec, repo.path()),
            None,
        );

        let typed_glob = "Run the checks in src/screen_tests/paired_reads/*.ts.";
        let refusal = mint_fence_citation_overlap_refusal(&plan, typed_glob, repo.path()).unwrap();
        assert!(
            refusal.contains("\"src/screen_tests/paired_reads/*.ts\""),
            "{refusal}"
        );
    }
}

#[test]
fn config_value_wildcards_are_not_file_citations() {
    let citations = folded_spec_path_citations("## design\nSet tsconfig include to `src/**` and `tests/**`.\nSet biome.json checked-files to \".github/workflows/*\" and `scripts/*.mjs`.\nThe config literal is `crates/*/src/**`.\nEdit src/config.ts.").unwrap();
    assert!(citations.contains("src/config.ts"));
    assert!(!citations.contains("src/"));
    assert!(!citations.contains("scripts/"));
    assert!(folded_spec_path_citations("The tsconfig slice fence is src/**.").is_err());
}

#[test]
fn command_line_globs_in_code_are_not_file_citations() {
    // This example places the command apart from its configuration note so
    // citation detection has to recognize the command line itself.
    let ruling = "The citation ruling described it as `'node --test test/*.node.mjs', a configuration value`.";
    assert!(
            folded_spec_path_citations(ruling).is_ok(),
            "a command argument stays a command argument when the ruling calls it a configuration value"
        );
    let folded = "The fold carried the glob into a new sentence: `node --test test/*.node.mjs`.\nThis is a configuration value.";
    assert!(
            folded_spec_path_citations(folded).is_ok(),
            "moving the configuration note to another sentence must not turn a command argument into a file citation"
        );
    assert!(
        folded_spec_path_citations("Run `node --test test/known.node.mjs`.")
            .expect("a concrete command argument is not a file citation")
            .is_empty()
    );

    assert!(
        folded_spec_path_citations("Run `node --test test/*.node.mjs && test/*.node.mjs`.")
            .is_err(),
        "a glob in the next shell command is not an argument to the preceding command"
    );

    let fenced_commands = "Run the checks:\n```sh\nnode --test test/*.node.mjs\ncargo test -- test/*.rs\nbun test test/*.test.ts\npytest test/*.py\nmy-checker verify test/custom/*.data\n```";
    assert!(
        folded_spec_path_citations(fenced_commands).is_ok(),
        "globs passed to test commands in fenced code are command arguments"
    );
}

#[test]
fn prose_wildcard_refusal_states_the_command_argument_rule() {
    let refusal = folded_spec_path_citations("The test files are in test/*.node.mjs.")
        .expect_err("a prose glob that cites files still needs concrete citations");
    assert!(refusal.contains("test/*.node.mjs"), "{refusal}");
    assert!(
            refusal.contains("command arguments inside Markdown code spans or fenced command blocks are not file citations"),
            "the refusal must describe the exception that the extractor implements: {refusal}"
        );
    assert!(
        refusal.contains(
            "configuration-value lines are excluded unless they also describe slice fences"
        ),
        "the existing configuration-value exception must remain documented: {refusal}"
    );
    assert!(
        folded_spec_path_citations("The relevant files are `test/*.node.mjs`.").is_err(),
        "a code span containing only a glob is not a command line"
    );
}

fn stage_mint_fence_file(root: &std::path::Path, path: &str) {
    let output = Command::new("git")
        .current_dir(root)
        .args(["add", "--", path])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git add {path}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn real_slice_fences_refuse_unmatched_globs_and_outside_paths() {
    let root = prefrontal_core_store::scratch_root().join(format!(
        "spec-fence-{}",
        format!("{}-{}", std::process::id(), now_ms())
    ));
    crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(&root);
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/live.rs"), "").unwrap();
    stage_mint_fence_file(&root, "src/live.rs");
    let plan: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "files", "acceptance_criteria": ["Change files"], "dependencies": [],
        "file_fence": ["src/*.rs", "src/missing/*.rs", "../outside.rs"]
    }]}))
    .unwrap();
    let refusal =
        mint_fence_citation_overlap_refusal(&plan, "Set tsconfig include to `src/**`.", &root)
            .unwrap();
    assert!(refusal.contains("src/missing/*.rs"), "{refusal}");
    assert!(
        refusal.contains("glob matches no repository files"),
        "{refusal}"
    );
    assert!(refusal.contains("../outside.rs"), "{refusal}");
    assert!(!refusal.contains("file_fence \"src/*.rs\""), "{refusal}");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn mint_glob_fence_does_not_follow_external_directory_symlinks() {
    let repo = prefrontal_test_support::ScratchDir::new("mint-glob-repo");
    let external = prefrontal_test_support::ScratchDir::new("mint-glob-external");
    let root = repo.path();
    crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(root);
    std::fs::write(external.path().join("ARCHITECTURE.md"), "").unwrap();
    std::os::unix::fs::symlink(external.path(), root.join("target")).unwrap();
    let plan: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "files", "acceptance_criteria": ["Change files"], "dependencies": [],
        "file_fence": ["**/ARCHITECTURE.md"]
    }]}))
    .unwrap();

    let refusal = mint_fence_citation_overlap_refusal(&plan, "", root).unwrap();
    assert_eq!(
        refusal,
        "slice \"files\" file_fence \"**/ARCHITECTURE.md\": glob matches no repository files; write a new folder as `new-folder/**`, and a new file by its full path"
    );

    std::fs::create_dir_all(root.join("docs/guide")).unwrap();
    std::fs::write(root.join("docs/guide/ARCHITECTURE.md"), "").unwrap();
    stage_mint_fence_file(root, "docs/guide/ARCHITECTURE.md");
    assert_eq!(mint_fence_citation_overlap_refusal(&plan, "", root), None);
}

#[test]
fn mint_glob_fence_refuses_untracked_only_matches() {
    let repo = prefrontal_test_support::ScratchDir::new("mint-glob-untracked");
    let root = repo.path();
    crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(root);
    std::fs::create_dir_all(root.join("docs/guide")).unwrap();
    std::fs::write(root.join("docs/guide/live.md"), "").unwrap();
    stage_mint_fence_file(root, "docs/guide/live.md");
    std::fs::write(root.join("docs/local.md"), "").unwrap();
    let plan: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "files", "acceptance_criteria": ["Change files"], "dependencies": [],
        "file_fence": ["docs/*.md"]
    }]}))
    .unwrap();

    let refusal = mint_fence_citation_overlap_refusal(&plan, "", root).unwrap();
    assert_eq!(
        refusal,
        "slice \"files\" file_fence \"docs/*.md\": glob matches no repository files; write a new folder as `new-folder/**`, and a new file by its full path"
    );
}

#[test]
fn new_directory_subtree_fences_mint_but_other_unmatched_globs_refuse() {
    let root = prefrontal_core_store::scratch_root().join(format!(
        "spec-new-fence-{}-{}",
        std::process::id(),
        now_ms()
    ));
    crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(&root);
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/live.rs"), "").unwrap();
    let spec_text = "Set tsconfig include to `src/**`.";

    let new_directory: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "new-crate", "acceptance_criteria": ["Create the crate"], "dependencies": [],
        "file_fence": ["crates/brand-new/**"]
    }]}))
    .unwrap();
    assert!(
        mint_fence_citation_overlap_refusal(&new_directory, spec_text, &root).is_none(),
        "a directory subtree fence can target files created by its slice"
    );

    let outside: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "outside", "acceptance_criteria": ["Change files"], "dependencies": [],
        "file_fence": ["../outside/**"]
    }]}))
    .unwrap();
    let refusal = mint_fence_citation_overlap_refusal(&outside, spec_text, &root).unwrap();
    assert!(refusal.contains("../outside/**"), "{refusal}");
    assert!(
        refusal.contains("path is outside the repository"),
        "{refusal}"
    );

    let unmatched: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "unmatched", "acceptance_criteria": ["Change files"], "dependencies": [],
        "file_fence": ["src/**/*.nomatch"]
    }]}))
    .unwrap();
    let refusal = mint_fence_citation_overlap_refusal(&unmatched, spec_text, &root).unwrap();
    assert!(refusal.contains("src/**/*.nomatch"), "{refusal}");
    assert!(
        refusal.contains("glob matches no repository files"),
        "{refusal}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn mint_directory_fences_accept_both_forms_and_normalize_at_integration_ref() {
    let rt = runtime();
    let root = &rt.core_ctx.project_root;
    crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(root);
    std::fs::create_dir_all(root.join("packages/aft-bridge")).unwrap();
    std::fs::write(root.join("packages/aft-bridge/index.ts"), "export {};").unwrap();
    for args in [vec!["add", "packages"], vec!["commit", "-m", "directory"]] {
        assert!(Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
    for directory in ["packages/aft-bridge", "packages/slice-created"] {
        for suffix in ["/", "/**"] {
            let fence = format!("{directory}{suffix}");
            let mut plan: SpecSlicePlan = serde_json::from_value(json!({"schema":1,"slices":[{
                "id":"bridge","acceptance_criteria":["Implement bridge"],"dependencies":[],
                "file_fence":[fence]
            }]}))
            .unwrap();
            assert_eq!(mint_directory_fence_refusal_at(&plan, root, "main"), None);
            assert_eq!(
                mint_fence_citation_overlap_refusal(
                    &plan,
                    &format!("The slice file_fence is `{fence}`."),
                    root
                ),
                None
            );
            normalize_mint_fences(&mut plan);
            assert_eq!(plan.slices[0].file_fence, vec![format!("{directory}/")]);
            let directories = BTreeSet::from([format!("{directory}/")]);
            assert_eq!(
                folded_spec_path_citations_with_directory_fences(
                    &format!("Fence `{fence}`."),
                    &directories
                )
                .unwrap(),
                directories
            );
        }
    }
    let plan: SpecSlicePlan = serde_json::from_value(json!({"schema":1,"slices":[{
        "id":"bridge","acceptance_criteria":["Implement bridge"],"dependencies":[],
        "file_fence":["packages/aft-bridge/**"]
    }]}))
    .unwrap();
    let refusal = mint_fence_citation_overlap_refusal(
        &plan,
        "The relevant files are `packages/aft-bridge/*.ts`.",
        root,
    )
    .unwrap();
    assert!(
        refusal.contains("packages/aft-bridge/*.ts") && refusal.contains("dir/"),
        "{refusal}"
    );
    let mut blob = plan.clone();
    blob.slices[0].file_fence = vec!["packages/aft-bridge/index.ts/".to_string()];
    assert!(mint_directory_fence_refusal_at(&blob, root, "main")
        .unwrap()
        .contains("not a directory"));
}

#[test]
fn quoted_wildcard_in_stored_ruling_sections_is_not_a_fence_citation() {
    let root = prefrontal_core_store::scratch_root().join(format!(
        "spec-ruling-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let plan: SpecSlicePlan = serde_json::from_value(json!({"schema": 1, "slices": [{
        "id": "workflow", "acceptance_criteria": ["Change workflow"], "dependencies": [],
        "file_fence": [".github/workflows/ci.yml", ".github/workflows/release.yaml"]
    }]}))
    .unwrap();
    let sentence = "The folded spec cites `.github/workflows/*`, a directory. It stands for exactly two files…";
    for section in [
        "chair_rulings__refire_",
        "owner_rulings",
        "chair_rulings_v3",
    ] {
        let mut document = SpecDocument::new();
        document.sections.insert(
            "design".into(),
            "Edit .github/workflows/ci.yml and .github/workflows/release.yaml.".into(),
        );
        document.sections.insert(section.into(), sentence.into());
        assert!(
            mint_document_fence_citation_overlap_refusal(&plan, &document, &root).is_none(),
            "{section}"
        );
        document.sections.insert("design".into(), sentence.into());
        assert!(
            mint_document_fence_citation_overlap_refusal(&plan, &document, &root).is_some(),
            "body citations remain checked"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn closed_question_record_with_ruling_and_answer_passes_intake() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("closed-question-spec.md");
    let draft = valid_spec_draft().replace(
            "- None.",
            "- Was the migration boundary resolved?\n  ruling_id: ruling-17\n  answer: Use the first-planting boundary.",
        );
    std::fs::write(&draft_path, draft).unwrap();

    let validated = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .expect("a closed question record is provenance, not a live question");
    assert_eq!(validated.open_questions.len(), 1);
}

#[test]
fn draft_reference_preserves_the_whole_path_and_prefers_structured_draft() {
    let path = "/caller/checkout/spec draft.md";
    assert_eq!(
        draft_reference_from_prompt(&json!({"prompt": format!("draft:  {path}  ")}).to_string()),
        Some(path.to_string()),
    );
    assert_eq!(
        draft_reference_from_prompt(&format!("draft: {path}],  ")),
        Some(format!("{path}],")),
    );
    assert_eq!(
        draft_reference_from_prompt(
            &json!({"draft": format!("  {path}  "), "prompt": "draft: /caller/checkout/prefix"})
                .to_string()
        ),
        Some(path.to_string()),
    );
    assert_eq!(
        draft_reference_from_prompt(
            &json!({"draft": "  ", "prompt": "draft: /caller/checkout/prefix"}).to_string()
        ),
        None,
    );
}

#[tokio::test]
async fn draft_fire_preserves_spaces_and_never_reads_prefix_file() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("spec draft.md");
    let prefix_path = runtime.core_ctx.project_root.join("spec");
    let question = "Should the full draft path be used?";
    let prefix_question = "Should the prefix file be used?";
    for (path, item) in [(&draft_path, question), (&prefix_path, prefix_question)] {
        std::fs::write(
            path,
            valid_spec_draft().replace("- None.", &format!("- {item}")),
        )
        .unwrap();
    }
    let params = spec_consult_params(&runtime, &draft_path);
    let mut structured_params = spec_consult_params(&runtime, &prefix_path);
    structured_params["draft"] = json!(draft_path);
    let requests = [params, structured_params];
    for params in &requests {
        let error = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
            .await
            .expect_err("the exact draft's live question must refuse");
        assert_eq!(error.code, "draft_invalid");
        assert!(error.message.contains(question), "{error:?}");
        assert!(!error.message.contains(prefix_question), "{error:?}");
    }

    std::fs::remove_file(&draft_path).unwrap();
    for params in &requests {
        let error = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
            .await
            .expect_err("a missing full path must not fall back to an existing prefix");
        assert_eq!(error.code, "draft_invalid");
        assert!(
            error.message.contains("draft file does not exist"),
            "{error:?}"
        );
        assert!(
            error
                .message
                .contains(&draft_path.to_string_lossy().to_string()),
            "{error:?}"
        );
        assert!(!error.message.contains(prefix_question), "{error:?}");
    }
}

#[test]
fn answered_or_ruled_question_shapes_pass_fire_validation() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("resolved-question-spec.md");
    for field in ["answer", "ruling"] {
        for indent in ["", "  "] {
            let draft = valid_spec_draft().replace(
                "- None.",
                &format!("- Should X do Y?\n{indent}{field}: Yes, because Z."),
            );
            std::fs::write(&draft_path, draft).unwrap();

            let validated = validate_spec_draft_for_fire(
                &runtime.core_ctx.project_root.to_string_lossy(),
                &draft_path.to_string_lossy(),
                None,
                true,
            )
            .unwrap_or_else(|error| {
                panic!("{indent:?}{field}: must resolve the question: {error:?}")
            });
            assert_eq!(validated.open_questions.len(), 1);
        }
    }
}

#[tokio::test]
async fn repeated_draft_fire_refusal_reads_current_bytes_at_same_path() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join(".cortexkit/prefrontal/drafts/2026-10-26-flow-secret-use.md");
    std::fs::create_dir_all(draft_path.parent().unwrap()).unwrap();
    let params = spec_consult_params(&runtime, &draft_path);
    let old_question = "Version replacement: should the vault itself expire old versions?";
    let new_question = "Should the caller replace the secret version?";
    let modified = std::time::UNIX_EPOCH
        + Duration::from_secs(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        );
    let mut first_metadata: Option<std::fs::Metadata> = None;
    for (question, absent) in [(old_question, new_question), (new_question, old_question)] {
        let mut draft = valid_spec_draft().replace("- None.", &format!("- {question}"));
        // Keep size, inode, and timestamp unchanged so metadata-only caches
        // cannot hide an in-place rewrite of the draft.
        draft.push_str(&" ".repeat(1024 - draft.len()));
        std::fs::write(&draft_path, draft).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&draft_path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        let metadata = std::fs::metadata(&draft_path).unwrap();
        if let Some(first) = first_metadata.as_ref() {
            assert_eq!(metadata.len(), first.len());
            assert_eq!(metadata.modified().unwrap(), first.modified().unwrap());
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(metadata.ino(), first.ino());
            }
        } else {
            first_metadata = Some(metadata);
        }
        let error = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
            .await
            .expect_err("a live question must refuse before consult creation");
        assert_eq!(error.code, "draft_invalid");
        assert!(error.message.contains(question), "{error:?}");
        assert!(!error.message.contains(absent), "{error:?}");
    }
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let consult_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
        .unwrap();
    assert_eq!(consult_count, 0);
    std::fs::write(
        &draft_path,
        valid_spec_draft().replace(
            "- None.",
            &format!("- {new_question}\n  answer: Yes, because callers own version changes."),
        ),
    )
    .unwrap();
    let validated = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .expect("resolving the question at the same path must validate current bytes");
    assert!(String::from_utf8(validated.bytes)
        .unwrap()
        .contains(new_question));
}

#[test]
fn unresolved_question_refusal_includes_resolved_item_example() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("unresolved-question-spec.md");
    std::fs::write(
        &draft_path,
        valid_spec_draft().replace("- None.", "- Which migration boundary?"),
    )
    .unwrap();
    let error = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .expect_err("an unresolved item must refuse with an actionable example");
    assert_eq!(error.code, "draft_invalid");
    assert!(error.message.contains("answer: or ruling:"), "{error:?}");
    assert!(
        error
            .message
            .contains("## Open questions\n- Should X do Y?\n  answer: Yes, because Z."),
        "{error:?}"
    );
}

#[test]
fn wildcard_citation_is_refused_at_fire_with_the_mint_check_code() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("wildcard-citation-spec.md");
    std::fs::write(
        &draft_path,
        valid_spec_draft().replace(
            "Ship the bounded change.",
            "Ship the bounded change for crates/credentials-core/src/store_secret_*.rs.",
        ),
    )
    .unwrap();
    let error = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .expect_err("a wildcard citation mint would refuse must refuse at fire");
    assert_eq!(error.code, "draft_invalid");
    assert!(error.message.contains("citation_is_directory"), "{error:?}");
    assert!(error.message.contains("store_secret_"), "{error:?}");
}

#[test]
fn nested_bullets_under_answered_questions_pass_fire_validation() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("nested-question-spec.md");
    let questions = "- Which migration boundary?\n  ruling_id: ruling-17\n  answer: Use the first-planting boundary.\n  - Keep the first read atomic.\n    - Preserve its rollback path.\n- Which rollback boundary?\n  ruling_id: ruling-18\n  answer: Use the same transaction.";
    for front_matter in [false, true] {
        let draft = if front_matter {
            let indented = questions
                .lines()
                .map(|line| format!("  {line}"))
                .collect::<Vec<_>>()
                .join("\n");
            valid_spec_draft().replacen("---\n", &format!("---\nopen_questions:\n{indented}\n"), 1)
        } else {
            valid_spec_draft().replace("- None.", questions)
        };
        std::fs::write(&draft_path, draft).unwrap();

        let validated = validate_spec_draft_for_fire(
            &runtime.core_ctx.project_root.to_string_lossy(),
            &draft_path.to_string_lossy(),
            None,
            true,
        )
        .expect("nested answer details must not become live questions");
        assert_eq!(validated.open_questions.len(), 2);
        assert!(validated.open_questions[0].contains("- Preserve its rollback path."));
        assert!(validated.open_questions[1].starts_with("Which rollback boundary?"));
    }
}

#[test]
fn withdrawn_question_records_pass_fire_validation() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("withdrawn-question-spec.md");
    for field in ["ruling", "answer"] {
        for disposition in [
            "withdrawn by owner ruling",
            "withdrawn by the design team ruling",
            "withdrawn",
            "dropped",
            "closed",
        ] {
            let draft = valid_spec_draft().replace(
                "- None.",
                &format!("- Which migration boundary?\n  {field}: {disposition}"),
            );
            std::fs::write(&draft_path, draft).unwrap();

            let validated = validate_spec_draft_for_fire(
                &runtime.core_ctx.project_root.to_string_lossy(),
                &draft_path.to_string_lossy(),
                None,
                true,
            )
            .unwrap_or_else(|error| {
                panic!("{field}: {disposition} must close the question: {error:?}")
            });
            assert_eq!(validated.open_questions.len(), 1);
        }
    }
}

#[test]
fn live_question_refusal_explains_missing_and_unresolved_fields() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("question-reasons-spec.md");
    let draft = valid_spec_draft().replace(
            "- None.",
            "- No disposition?\n- Empty answer?\n  answer:\n- Empty ruling?\n  ruling:\n- Pending ruling?\n  ruling: pending\n- Pending answer?\n  ruling_id: owner-18\n  answer: unresolved",
        );
    std::fs::write(&draft_path, draft).unwrap();

    let error = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .err()
    .expect("live questions must refuse");
    assert_eq!(error.code, "draft_invalid");
    for expected in [
            "contains 5 live question item(s)",
            "No disposition?: needs a nonempty, resolved answer: or ruling: line",
            "Empty answer?: needs a nonempty, resolved answer: or ruling: line (answer not recognized: '')",
            "Empty ruling?: needs a nonempty, resolved answer: or ruling: line (ruling not recognized: '')",
            "Pending ruling?: needs a nonempty, resolved answer: or ruling: line (ruling not recognized: 'pending')",
            "Pending answer?: needs a nonempty, resolved answer: or ruling: line (answer not recognized: 'unresolved')",
        ] {
            assert!(error.message.contains(expected), "{error:?}");
        }
    assert!(!error.message.contains("no answer: line"), "{error:?}");
    assert!(!error.message.contains("no ruling: line"), "{error:?}");
}

fn fire_open_questions(
    runtime: &ManagerRuntime,
    name: &str,
    questions: &str,
) -> Result<ValidatedSpecDraft, ManagerOpError> {
    let draft_path = runtime.core_ctx.project_root.join(name);
    std::fs::write(
        &draft_path,
        valid_spec_draft().replace("- None.", questions),
    )
    .unwrap();
    validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
}

#[test]
fn deferring_answer_with_both_lines_names_the_deferral_on_every_fire() {
    let runtime = runtime();
    // Both lines are present and nonempty, but the answer leaves the values to
    // another team. The refusal must quote that wording, not call a line missing.
    let questions = "- Which migration boundary?\n  answer: Use the first-planting boundary.\n- Which ORCHARD bed ids does the planner map?\n  ruling: owner-ruling-7\n  answer: The ids, filled in later once ORCHARD supplies them.";
    let expected = "open question 2: the answer defers to someone else ('filled in later once ORCHARD supplies them'); write the decision itself, or keep it open and move the deferral to constraints";
    let mut messages = Vec::new();
    for _ in 0..2 {
        let error = fire_open_questions(&runtime, "deferring-spec.md", questions)
            .err()
            .expect("a deferring answer must keep the question live");
        assert_eq!(error.code, "draft_invalid");
        assert!(
            error.message.contains("contains 1 live question item(s)"),
            "{error:?}"
        );
        assert!(error.message.contains(expected), "{error:?}");
        for wrong in [
            "no answer: line",
            "no ruling: line",
            "no ruling: or answer: line",
            "needs a nonempty",
            "not recognized",
        ] {
            assert!(!error.message.contains(wrong), "{wrong}: {error:?}");
        }
        messages.push(error.message);
    }
    assert_eq!(
        messages[0], messages[1],
        "the same draft must refuse for the same reason"
    );
}

#[test]
fn deferral_wordings_refuse_with_the_quoted_phrase() {
    let runtime = runtime();
    for (answer, phrase) in [
        (
            "Values will be filled in once ORCHARD supplies them.",
            "will be filled in once ORCHARD supplies them",
        ),
        ("To be decided by ORCHARD.", "To be decided by ORCHARD"),
        ("ORCHARD will decide later", "decide later"),
        ("Use whatever ORCHARD picks, TBD", "TBD"),
        ("Pending ORCHARD input.", "Pending ORCHARD input"),
        (
            "Deferred to the ORCHARD team.",
            "Deferred to the ORCHARD team",
        ),
        (
            "It is up to ORCHARD to decide; we follow.",
            "up to ORCHARD to decide",
        ),
        (
            "Map the ids once ORCHARD provides them.",
            "once ORCHARD provides them",
        ),
        ("We will figure it out later", "figure it out later"),
    ] {
        let questions = format!("- Which ids?\n  ruling: owner-ruling-7\n  answer: {answer}");
        let error = fire_open_questions(&runtime, "deferral-wordings-spec.md", &questions)
            .err()
            .unwrap_or_else(|| panic!("{answer:?} must refuse as a deferral"));
        assert!(
            error.message.contains(&format!(
                "open question 1: the answer defers to someone else ('{phrase}')"
            )),
            "{answer:?}: {error:?}"
        );
    }
    // A ruling line that defers is named as the ruling.
    let error = fire_open_questions(
        &runtime,
        "deferral-wordings-spec.md",
        "- Which ids?\n  ruling: to be confirmed by ORCHARD",
    )
    .err()
    .expect("a deferring ruling must refuse");
    assert!(
        error.message.contains(
            "open question 1: the ruling defers to someone else ('to be confirmed by ORCHARD')"
        ),
        "{error:?}"
    );
}

#[test]
fn self_contained_answers_that_mention_people_or_later_steps_pass_fire_validation() {
    let runtime = runtime();
    for answer in [
            "Use the ORCHARD export ids; Alice from ORCHARD reviewed this choice, and the import step runs later.",
            "Keep the first-planting boundary. ORCHARD audits the rollout after it ships.",
            "Use the existing schema; later steps add metrics once the owner asks for them in review.",
            "Retry three times, then report to the operator when the server responds.",
        ] {
            let questions = format!("- Which ids?\n  ruling: owner-ruling-7\n  answer: {answer}");
            fire_open_questions(&runtime, "self-contained-spec.md", &questions)
                .unwrap_or_else(|error| panic!("{answer:?} states its decision: {error:?}"));
        }
    // A present line written with Markdown emphasis is still a present line.
    fire_open_questions(
        &runtime,
        "self-contained-spec.md",
        "- Which ids?\n  **Answer**: Use the ORCHARD export ids.",
    )
    .unwrap_or_else(|error| panic!("an emphasized answer label must resolve: {error:?}"));
}

#[test]
fn live_question_refusal_caps_entries_and_first_lines() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("many-question-spec.md");
    let first_line = format!("Q01 {}", "é".repeat(100));
    let mut questions = format!("- {first_line}\n  Continuation is not part of the preview.");
    for number in 2..=12 {
        questions.push_str(&format!("\n- Q{number:02} Which boundary?"));
    }
    std::fs::write(
        &draft_path,
        valid_spec_draft().replace("- None.", &questions),
    )
    .unwrap();

    let error = validate_spec_draft_for_fire(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
        true,
    )
    .err()
    .expect("live questions must refuse");
    assert_eq!(error.code, "draft_invalid");
    assert!(error.message.contains("contains 12 live question item(s)"));
    let preview = format!("Q01 {}...", "é".repeat(73));
    assert!(error.message.contains(&format!(
        "{preview}: needs a nonempty, resolved answer: or ruling: line"
    )));
    assert!(!error.message.contains(&first_line));
    assert!(!error
        .message
        .contains("Continuation is not part of the preview."));
    assert!(error
        .message
        .contains("Q10 Which boundary?: needs a nonempty, resolved answer: or ruling: line"));
    assert!(!error.message.contains("Q11"));
    assert!(!error.message.contains("Q12"));
    assert!(error
        .message
        .contains("2 more live question item(s) not shown."));
}

#[tokio::test]
async fn draft_over_budget_refuses_synchronously_with_size_budget_and_remedy() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("oversized-spec.md");
    let mut draft = valid_spec_draft().to_string();
    let padding = SPEC_DRAFT_MAX_BYTES + 1 - draft.len();
    draft = draft.replace(
        "Preserve the public contract.",
        &format!("Preserve the public contract.{}", "x".repeat(padding)),
    );
    assert_eq!(draft.len(), SPEC_DRAFT_MAX_BYTES + 1);
    std::fs::write(&draft_path, draft).unwrap();

    let error = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect_err("an oversized draft must refuse before consult creation");

    assert_eq!(error.code, "spec_draft_too_large");
    assert!(error.message.contains("100,001 of 100,000"));
    assert!(error.message.contains("exempt 0: none"));
    assert!(error.message.contains("fresh validation-only draft"));
    assert!(error.message.contains("counted 100,001 of 100,000"));
    assert!(error.message.contains("exempt 0: none"));
    assert!(
        error.message.contains("Sections over their equal"),
        "direct refusal must render the section-share breakdown: {}",
        error.message
    );
    assert!(
        error.message.contains("- constraints:"),
        "the oversized section must be named: {}",
        error.message
    );
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let consult_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        consult_count, 0,
        "the size refusal must precede classification"
    );
}

#[tokio::test]
async fn refire_assembly_over_budget_names_every_section_over_its_share() {
    let runtime = runtime();
    crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
        &runtime.core_ctx.project_root,
    );
    let source_id = "ct_refire_oversized_fold";
    crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign(&runtime, source_id, now_ms());
    let source_path = runtime.core_ctx.project_root.join("oversized-fold.md");
    let document = SpecDocument {
        schema: 1,
        append_only_files: Vec::new(),
        read_only: Vec::new(),
        fence_units: None,
        sections: BTreeMap::from([
            (
                "intent".to_string(),
                "Refire the folded document.".to_string(),
            ),
            (
                "constraints".to_string(),
                "Keep the budget explicit.".to_string(),
            ),
            (
                "acceptance_sketch".to_string(),
                "The guard refuses early.".to_string(),
            ),
            ("non_goals".to_string(), "No unbounded fire.".to_string()),
            ("open_questions".to_string(), "- None.".to_string()),
            ("largest".to_string(), "a".repeat(50_000)),
            ("second".to_string(), "b".repeat(25_000)),
            ("third".to_string(), "c".repeat(20_000)),
            ("fourth".to_string(), "d".repeat(10_000)),
            ("fifth".to_string(), "e".repeat(5_000)),
            ("sixth".to_string(), "f".repeat(1_000)),
        ]),
        validation_notes: Vec::new(),
        mint: SpecMintPolicy::Auto,
    };
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();

    connection
        .execute(
            "UPDATE campaign
                 SET phase='failed', terminal_outcome='spec_round_failed', spec_draft_path=?2,
                     spec_document_json=?3
                 WHERE campaign_id=?1",
            rusqlite::params![
                source_id,
                source_path.to_string_lossy(),
                serde_json::to_string(&document).unwrap(),
            ],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE consult SET phase='failed' WHERE consult_id=?1",
            [source_id],
        )
        .unwrap();
    drop(connection);

    let receipt = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            json!({
                "prompt": "",
                "callerKind": "primary",
                "callerProviderId": "provider",
                "callerDirectory": runtime.core_ctx.project_root,

                "availableModels": ["mock/model"],
                "refire": source_id,
            }),
        )
        .await
        .expect("an oversized lineage fold must be admitted to the fold path");
    assert!(
        receipt["consultId"].as_str().is_some(),
        "refire receipt: {receipt}"
    );
    assert_ne!(receipt["errorCode"], json!("spec_draft_too_large"));
}

#[tokio::test]
async fn one_refusal_names_front_matter_empty_intent_and_missing_sections() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("three-defects.md");
    std::fs::write(&draft_path, three_phase_invalid_spec_draft()).unwrap();

    let error = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect_err("all shape defects must share one refusal");
    assert!(error.message.contains("front matter must start with ---"));
    assert!(error.message.contains("intent must be non-empty"));
    assert!(error.message.contains("## constraints"));
}

#[test]
fn spec_campaign_role_legs_resume_pins_as_role_material() {
    let runtime = runtime();
    let campaign = create_runtime_consult(&runtime, "ct-spec-role-material", &[]);
    let tool_catalog = crate::persona::manifest::ToolCatalog::default();
    crate::campaign::role_pin_map::mint_spec_campaign_role_pins(
        &*runtime.store,
        &campaign.consult_id,
        &runtime.core_ctx.project_root,
        None,
        &tool_catalog,
    )
    .expect("mint campaign roles");

    let (gather, gather_message) = crate::spec::gather::spec_gather_role_leg(
        &*runtime.store,
        &campaign.consult_id,
        "gather request".to_string(),
        &tool_catalog,
    )
    .expect("gather role leg");
    let (member, member_message) = crate::spec::campaign::spec_member_role_leg(
        &*runtime.store,
        &campaign.consult_id,
        "member request".to_string(),
        &tool_catalog,
    )
    .expect("member role leg");
    let (aggregator, aggregator_message) = crate::spec::campaign::spec_aggregator_role_leg(
        &*runtime.store,
        &campaign.consult_id,
        "aggregator request".to_string(),
        &tool_catalog,
    )
    .expect("aggregator role leg");

    let gather_material = gather.clone();
    for (role, material) in [
        ("spec.gather", gather),
        ("spec.member", member),
        ("spec.aggregator", aggregator),
    ] {
        assert_eq!(material.inventory_id(), role);
        assert!(!material.fixed_prefix().is_empty());
    }
    assert_eq!(gather_message.as_str(), "gather request");
    assert_eq!(member_message.as_str(), "member request");
    // The campaign's first gather fills the pinned limit slot with the ceiling it
    // is sent under; two ceilings prove the number is not fixed text.
    for ceiling in [40_000_usize, 333_333] {
        let system =
            crate::spec::gather::spec_gather_system_prompt(&gather_material, Some(ceiling));
        assert_eq!(
            crate::gather_prompt::token_counts_stated(&system),
            vec![ceiling],
            "{system}"
        );
        assert!(!system.contains(crate::spec::gather::SPEC_GATHER_PACKAGE_LIMIT_SLOT));
    }
    assert_eq!(aggregator_message.as_str(), "aggregator request");
}

#[test]
fn draft_refusal_names_required_grammar_and_draft_scaffolder() {
    let runtime = runtime();
    let draft_path = runtime
        .core_ctx
        .project_root
        .join("actionable-invalid-spec.md");
    std::fs::write(&draft_path, three_phase_invalid_spec_draft()).unwrap();
    let refusal = validate_spec_draft(
        &runtime.core_ctx.project_root.to_string_lossy(),
        &draft_path.to_string_lossy(),
        None,
    )
    .unwrap_err();
    assert!(refusal.contains(
        "## intent, ## constraints, ## acceptance sketch, ## non-goals, ## open_questions"
    ));
    assert!(refusal.contains("Front matter is required"));
    assert!(refusal.contains("work(action=\"spec\", draft=\"<absolute path>\")"));
}

#[tokio::test]
async fn spec_fire_records_mechanical_plan_without_classify_llm_or_clarify_ask() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-mechanical-spec", &[]);
    let draft_path = runtime.core_ctx.project_root.join("mechanical-spec.md");
    let draft_bytes = valid_spec_draft().as_bytes().to_vec();
    std::fs::write(&draft_path, &draft_bytes).unwrap();
    let canonical_path = std::fs::canonicalize(&draft_path).unwrap();
    let snapshot = SpecDraftSnapshot {
        draft_path: canonical_path.to_string_lossy().into_owned(),
        draft_digest: sha256_bytes(&draft_bytes),
        draft_bytes,
    };
    runtime
        .store
        .backfill_spec_draft_snapshot(&consult.consult_id, &snapshot, now_ms())
        .unwrap();
    let roster = json!([
        {"model": "mock/spec-0"},
        {"model": "mock/spec-1"},
        {"model": "mock/spec-2"}
    ]);
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
            .execute(
                "UPDATE consult
                 SET prompt_json=?1,roster_json=?2,selection_mode='roster',effective_config_json=?3
                 WHERE consult_id=?4",
                rusqlite::params![
                    json!({
                        "prompt": format!("draft: {}", canonical_path.display()),
                        "requestedKind": "spec"
                    })
                    .to_string(),
                    roster.to_string(),
                    crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::qualification_config(5, 91.0).to_string(),
                    consult.consult_id,
                ],
            )
            .unwrap();
    drop(connection);

    let initial = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &initial)
        .await
        .unwrap());
    let classified = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let requested = classified
        .plan_view
        .as_ref()
        .expect("mechanical classify row must be visible")
        .requested_plan();
    assert_eq!(requested["route"], "spec");
    assert_eq!(requested["class"], "SPEC");
    assert_eq!(requested["panel_spec"]["size"], 4);
    assert_eq!(requested["panel_spec"]["iq_floor"], 0.0);
    assert_eq!(requested["spec"]["complexity_estimate"], "small");
    assert_eq!(requested["spec"]["rigor_assessed"], "r1");
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let (llm_attempts, mechanical): (i64, i64) = connection
        .query_row(
            "SELECT
                   (SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1 AND phase='classify'),
                   (SELECT mechanical FROM classify_attempt WHERE consult_id=?1)",
            [&consult.consult_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(llm_attempts, 0);
    assert_eq!(mechanical, 1);
    drop(connection);

    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &classified)
        .await
        .unwrap());
    let promoted = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(promoted.consult.kind, ConsultKind::Spec);
    assert_eq!(promoted.consult.phase, LifecyclePhase::Gather);
    let executed = promoted
        .plan_view
        .as_ref()
        .and_then(|view| view.executed_plan())
        .unwrap();
    assert_eq!(executed["panel_spec"]["size"], 4);
    assert_eq!(executed["panel_spec"]["iq_floor"], 0.0);

    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
            .execute(
                "INSERT INTO consult_evidence
                 (consult_id,unit_id,unit_seq,kind,unit_json,superseded_by,producer_key,source_fingerprint,created_at)
                 VALUES (?1,'ev-mechanical',1,'git_fact','{}',NULL,'test','test',?2)",
                rusqlite::params![consult.consult_id, now_ms()],
            )
            .unwrap();
    connection
        .execute(
            "UPDATE consult SET gatherer_failed=1 WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
    drop(connection);
    let gathering = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert!(runtime
        .campaign
        .drive_campaign_gather(runtime.owned_campaign_ports(), &gathering)
        .await
        .unwrap());
    assert_eq!(
        runtime
            .store
            .get_campaign(&consult.consult_id)
            .unwrap()
            .unwrap()
            .phase,
        CampaignPhase::SpecRoundsPending
    );
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
            connection
                .query_row(
                    "SELECT COUNT(*) FROM ask_requests WHERE task_id=?1 AND request_id LIKE 'clarify-%'",
                    [&consult.consult_id],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            0
        );
}

#[test]
fn convergence_diagnostics_report_what_the_guards_did_and_flag_a_rising_first_round() {
    let round = |round: i64, blocking: u32, validation: &str| SpecRoundRecord {
        campaign_id: "ct_x".to_string(),
        round,
        findings_json: "[]".to_string(),
        finding_counts_json: format!("{{\"blocking\":{blocking}}}"),
        accepted_sections_json: "{}".to_string(),
        aggregator_json: "{}".to_string(),
        validation_json: validation.to_string(),
        created_at: 0,
    };

    // A rising first round is a warning sign: such campaigns rarely converge.
    let rising = vec![
        round(
            0,
            32,
            r#"{"fold_conflict_suppressed":[],"indicted_unrevised":[]}"#,
        ),
        round(
            1,
            40,
            r#"{"fold_conflict_suppressed":["glossary"],"indicted_unrevised":["design"],"shrink_suppressed":[{"section":"interfaces","old_len":10856,"new_len":1673,"reason":"shrink"}]}"#,
        ),
    ];
    let text = render_spec_convergence_diagnostics(&rising, &[]);
    assert!(
        text.contains(
            "Round 0: blocking 32 · fold suppressed: none · indicted but unrevised: none"
        ),
        "an empty guard record must read as 'none', never as absent: {text}"
    );
    assert!(
        text.contains("fold suppressed: glossary")
            && text.contains("indicted but unrevised: design")
            && text.contains("shrink refused: interfaces (10856 -> 1673 bytes, shrink)"),
        "the guards' own decisions must be named: {text}"
    );
    assert!(
        text.contains("RAISED the blocking count (32 to 40)") && text.contains("7%"),
        "a rising first round must carry the measured warning: {text}"
    );

    // The good shape must NOT inherit the warning.
    let falling = vec![
        round(0, 31, r#"{"fold_conflict_suppressed":[]}"#),
        round(1, 9, r#"{"fold_conflict_suppressed":[]}"#),
    ];
    let text = render_spec_convergence_diagnostics(&falling, &[]);
    assert!(
        text.contains("31 to 9") && text.contains("56%"),
        "a falling first round reports the converging shape: {text}"
    );
    assert!(
        !text.contains("RAISED"),
        "a falling first round must not carry the warning: {text}"
    );

    // A round predating the guards must say so rather than claim 'none': the
    // whole point of the distinction is that absent and empty differ.
    let legacy = vec![round(0, 5, "{}")];
    let text = render_spec_convergence_diagnostics(&legacy, &[]);
    assert!(
        text.contains("fold suppressed: not recorded"),
        "a missing guard record must be distinguishable from an empty one: {text}"
    );
}

#[test]
fn spec_report_clusters_convergent_findings_verbatim_and_reports_distinct_raw_counts() {
    let finding = |detail: &str| SpecFinding {
        id: None,
        category: SpecFindingCategory::Coherence,
        detail: detail.to_string(),
        blocking: true,
        section: Some("design / d-07".to_string()),
        evidence_need: None,
    };
    let longest = "The design omits an explicit retry state transition, so recovery cannot distinguish retry from completion in the worker protocol.";
    let convergent = "Recovery cannot distinguish retry from completion because the design lacks an explicit retry state transition.";
    let distinct =
        "The design does not name the owner who approves a rollback after a rejected artifact.";
    let known_sections = vec!["design".to_string()];
    let rendered = render_spec_findings(
        &[finding(longest), finding(convergent), finding(distinct)],
        &known_sections,
    );
    assert_eq!(
        rendered.matches("- category:").count(),
        2,
        "two convergent members must render as one cluster beside the distinct finding: {rendered}"
    );
    assert!(
        rendered.contains(longest),
        "the longest member must be rendered byte-for-byte, never paraphrased: {rendered}"
    );
    assert!(
        rendered.contains(convergent) && rendered.contains("<details>"),
        "the shorter member must remain in collapsed detail, not be dropped: {rendered}"
    );
    assert!(
        rendered.contains("seats: 2/4"),
        "the convergent cluster must name its seat count: {rendered}"
    );

    let round = |round: i64, findings: Vec<SpecFinding>| SpecRoundRecord {
        campaign_id: "ct_clustered_findings".to_string(),
        round,
        finding_counts_json: json!({
            "blocking": findings.iter().filter(|finding| finding.blocking).count()
        })
        .to_string(),
        findings_json: serde_json::to_string(&findings).unwrap(),
        accepted_sections_json: "{}".to_string(),
        validation_json: "{}".to_string(),
        aggregator_json: "{}".to_string(),
        created_at: 0,
    };
    let first = round(
        0,
        vec![finding(longest), finding(convergent), finding(distinct)],
    );
    let second = round(1, vec![finding(longest), finding(convergent)]);

    let ledger = render_spec_round_ledger(&first, &known_sections);
    assert!(
        ledger.contains("Round 0: blocking 2 (3 raw)"),
        "the round ledger must report distinct blocking clusters and retain raw count: {ledger}"
    );
    let convergence =
        render_spec_convergence_diagnostics(&[first.clone(), second], &known_sections);
    assert!(
        convergence.contains("Round 0: blocking 2 (3 raw)")
            && convergence.contains("blocking count from 2 to 1"),
        "the trajectory must use distinct blocking counts: {convergence}"
    );
    let wake = spec_failure_notify_digest(
        "spec_round_failed",
        std::slice::from_ref(&first),
        &known_sections,
        None,
    );
    assert!(
        wake.starts_with(
            "Terminal: round cap reached at round 0 with blocking 2 (3 raw) still open"
        ),
        "the terminal wake must report the distinct and raw blocking counts: {wake}"
    );
}
