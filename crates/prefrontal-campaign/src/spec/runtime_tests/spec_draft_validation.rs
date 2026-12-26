use std::collections::BTreeMap;

use super::{
    enforce_spec_draft_size, missing_spec_draft_sections, spec_document_from_draft,
    spec_recommended_sections_note, validate_spec_draft, SpecMintPolicy, ValidatedSpecDraft,
    SPEC_DRAFT_MAX_BYTES, SPEC_REFIRE_RULINGS_SECTION,
};

#[test]
fn refire_rulings_bytes_are_exempt_from_the_owner_budget() {
    // A draft under budget on its own can cross the ceiling only because the
    // pipeline assembled its rulings section. The budget must ignore bytes the
    // owner cannot cut.
    let assembled = vec![b'x'; SPEC_DRAFT_MAX_BYTES + 2_032];
    let breakdown = vec![(SPEC_REFIRE_RULINGS_SECTION.to_string(), 3_676usize)];
    enforce_spec_draft_size(&assembled, &breakdown)
        .expect("owner bytes under budget must fire despite assembled rulings");

    // Without the exempt section the same bytes refuse: the exemption is
    // keyed on the pipeline section, not on refires generally.
    let owner_only = vec![("acceptance sketch".to_string(), 3_676usize)];
    let refused = enforce_spec_draft_size(&assembled, &owner_only)
        .expect_err("owner bytes over budget must still refuse");
    assert_eq!(refused.code, "spec_draft_too_large");

    // Owner text alone over the ceiling refuses even WITH rulings present,
    // and the refusal names the exemption so the remedy reads as the
    // owner's to apply.
    let assembled = vec![b'x'; SPEC_DRAFT_MAX_BYTES + 10_000];
    let breakdown = vec![(SPEC_REFIRE_RULINGS_SECTION.to_string(), 3_676usize)];
    let refused = enforce_spec_draft_size(&assembled, &breakdown)
        .expect_err("owner overage refuses despite the exemption");
    assert_eq!(
        refused.message.lines().next(),
        Some("counted 106,324 of 100,000 (raw 110,000; exempt 3,676: chair_rulings__refire_)")
    );
}

fn validate_test_draft(contents: &str) -> ValidatedSpecDraft {
    // A (pid, nanos) pair is NOT unique across parallel test threads: two tests in
    // the same tick share a directory and read each other's draft.md. The counter
    // makes the name unique regardless of clock resolution.
    static DRAFT_DIR_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-test-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        DRAFT_DIR_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let draft = dir.join("draft.md");
    std::fs::write(&draft, contents).unwrap();
    let validated = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None).unwrap();
    std::fs::remove_dir_all(&dir).ok();
    validated
}

#[test]
fn spec_evidence_exclude_preserves_includes_and_validates_prefixes() {
    let front_matter = "evidence: { include: [docs/guide.md], exclude: [./crates_old/] }";
    let text = format!("---\n{front_matter}\n---\n\n## intent\n\nReview the current source.\n");
    let draft = validate_test_draft(&text);
    assert_eq!(draft.includes, ["docs/guide.md"]);
    assert_eq!(draft.evidence_excludes, ["crates_old"]);
    for path in ["../crates_old", "/crates_old", ".", "crates_old/**"] {
        assert!(
            super::spec_front_matter_evidence_includes(&format!(
                "evidence: {{ exclude: [{path}] }}"
            ))
            .is_err(),
            "accepted {path}"
        );
    }
}

fn append_only_test_plan() -> prefrontal_core::campaign::spec::SpecSlicePlan {
    use prefrontal_core::campaign::spec::{SpecSlice, SpecSlicePlan};

    SpecSlicePlan {
        schema: 1,
        slices: [
            ("S1", "crates/alpha/src/lib.rs"),
            ("S2", "crates/beta/src/lib.rs"),
        ]
        .into_iter()
        .map(|(id, fence)| SpecSlice {
            id: id.into(),
            acceptance_criteria: vec![format!("{id} passes.")],
            dependencies: Vec::new(),
            file_fence: vec![fence.into()],
        })
        .collect(),
        declared_slice_count: Some(2),
        shared_serialized_paths: Vec::new(),
    }
}

fn fire_append_only_draft(front_matter: &str) -> Result<ValidatedSpecDraft, String> {
    let draft = format!(
        "---\nintent: Record audit rows\n{front_matter}\n---\n\n\
         ## constraints\n\nKeep provenance.\n\n\
         ## acceptance_sketch\n\nAudit rows are recorded.\n\n\
         ## non_goals\n\nNo unrelated edits.\n\n\
         ## open_questions\n\nNone.\n"
    );
    super::validate_spec_draft_snapshot_for_fire("draft.md".into(), draft.into_bytes(), None, true)
        .map_err(|error| error.message)
}

#[test]
fn fire_append_only_rejects_invalid_file_shapes() {
    for path in [
        "docs/*.md",
        "../outside.toml",
        "/abs/audit.md",
        "docs/",
        "docs\\audit.md",
    ] {
        let error = fire_append_only_draft(&format!("append_only_files: [{path}]"))
            .expect_err("invalid append-only file must be refused at fire");
        assert!(
            error.contains("append_only_files") && error.contains(&format!("{path:?}")),
            "{error}"
        );
    }
}

#[test]
fn fire_append_only_rejects_read_only_overlap() {
    for (file, read_only) in [
        ("docs/audit.md", "docs/"),
        ("docs/audit.md", "docs/audit.md"),
        ("docs/audit.md", "docs/audit.md/nested/"),
    ] {
        let error = fire_append_only_draft(&format!(
            "append_only_files: [{file}]\nread_only: [{read_only}]"
        ))
        .expect_err("mint would refuse the injected fence");
        assert!(
            error.contains("append_only_files") && error.contains(file),
            "{error}"
        );
        assert!(
            error.contains("read_only") && error.contains(read_only),
            "{error}"
        );
    }
}

#[test]
fn fire_append_only_valid_list_survives_later_validation_and_mint() {
    use prefrontal_core::campaign::spec::{validated_append_only_files, MintSlicePlanOutcome};

    let draft = fire_append_only_draft("append_only_files: [docs/audit.md]\nread_only: [other/]")
        .expect("valid draft fires");
    let document = spec_document_from_draft(&draft);
    assert_eq!(document.append_only_files, ["docs/audit.md"]);
    assert_eq!(
        validated_append_only_files(&document.append_only_files).unwrap(),
        document.append_only_files
    );
    let plan = serde_json::json!({"slice_plan": append_only_test_plan()});
    let outcome = prefrontal_core::campaign::mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
        &plan, "test-mint", 0,
        prefrontal_core::campaign::SpecPlanCaps::default(),
        prefrontal_core::campaign::SpecSlicePlanExecution::Unserialized,
        &document.append_only_files,
    );
    assert!(
        matches!(outcome, MintSlicePlanOutcome::Present(_)),
        "{outcome:?}"
    );
}

#[test]
fn fence_alias_for_same_file_still_orders_slices() {
    use prefrontal_core::campaign::spec::{
        validate_slice_plan_with_execution, SpecPlanCaps, SpecSlicePlan, SpecSlicePlanExecution,
    };
    use std::path::Path;

    let mut plan = append_only_test_plan();
    let validate = |plan: &SpecSlicePlan| {
        validate_slice_plan_with_execution(
            plan,
            SpecPlanCaps::default(),
            SpecSlicePlanExecution::Unserialized,
        )
    };
    let literal = "src/engine.rs";
    let alias = "src//./engine.rs";
    assert_eq!(Path::new(alias), Path::new(literal));
    plan.slices[0].file_fence = vec![literal.into()];
    plan.slices[1].file_fence = vec![alias.into()];

    assert!(super::mint_slice_fence_refusals(&plan, Path::new(".")).is_empty());
    assert_eq!(
        super::CampaignService::spec_slice_fence_shared_paths(
            &plan.slices[0].file_fence,
            &plan.slices[1].file_fence,
            &[],
        ),
        [literal],
        "literal fences for the same file need a shared-path wait",
    );
    assert_eq!(validate(&plan).fence_overlap_files, [literal]);

    super::normalize_mint_fences(&mut plan);
    assert_eq!(plan.slices[1].file_fence, [literal]);

    plan.slices[1].file_fence = vec!["src//../src/engine.rs".into()];
    assert!(!super::mint_slice_fence_refusals(&plan, Path::new(".")).is_empty());
    assert!(!validate(&plan).valid);
}

#[test]
fn draft_section_gate_names_missing_constraints_and_advisory_omissions() {
    let names = ["intent", "Acceptance Sketch", "non-goals", "open questions"];
    let (missing_required, missing_recommended) = missing_spec_draft_sections(names);
    assert_eq!(missing_required, vec!["constraints"]);
    assert_eq!(
        missing_recommended,
        vec!["glossary", "design", "interfaces", "open_assumptions"]
    );
    assert!(spec_recommended_sections_note(&missing_recommended).contains("glossary"));
}

#[test]
fn draft_shape_treats_unknown_level_two_headings_as_section_body() {
    let validated = validate_test_draft(
        r#"---
intent: Preserve the complete draft
---

## intent

Preserve the complete draft.

## constraints

Keep the public contract.

## acceptance_sketch

## S1: catalog refresh

- The catalog refreshes.

## S2

- The second slice passes.

## non_goals

No unrelated edits.

## open_questions

None.
"#,
    );

    assert!(missing_spec_draft_sections(validated.sections.keys())
        .0
        .is_empty());
    let acceptance = &validated.sections["acceptance_sketch"];
    assert!(acceptance.contains("## S1: catalog refresh"));
    assert!(acceptance.contains("## S2\n\n- The second slice passes."));
    assert!(!validated.sections.contains_key("s1__catalog_refresh"));
    assert!(!validated.sections.contains_key("s2"));
}

#[test]
fn draft_document_records_recommended_omissions_without_blocking() {
    let draft = ValidatedSpecDraft {
        path: "/tmp/draft.md".to_string(),
        digest: "d".repeat(64),
        bytes: Vec::new(),
        sections: BTreeMap::from([
            ("intent".to_string(), "Ship it".to_string()),
            ("constraints".to_string(), "Keep scope bounded".to_string()),
            (
                "acceptance_sketch".to_string(),
                "An observable result".to_string(),
            ),
            ("non_goals".to_string(), "No unrelated work".to_string()),
            ("open_questions".to_string(), "None".to_string()),
        ]),
        open_questions: Vec::new(),
        rounds_cap: None,
        integration_ref: None,
        root: None,
        includes: Vec::new(),
        evidence_excludes: Vec::new(),
        append_only_files: Vec::new(),
        read_only: Vec::new(),
        fence_units: None,
        validation_only: false,
        mint: SpecMintPolicy::Auto,
        slice_demand: Default::default(),
        deferral: None,
    };
    let document = spec_document_from_draft(&draft);
    assert!(document.has_required_sections());
    assert_eq!(document.validation_notes.len(), 1);
    assert!(document.validation_notes[0].contains("glossary"));
    assert!(document.validation_notes[0].contains("open_assumptions"));
}

#[test]
fn heading_spelling_variants_satisfy_the_required_gate() {
    for acceptance in [
        "Acceptance Sketch",
        "acceptance_sketch",
        "ACCEPTANCE-SKETCH",
    ] {
        let names = [
            "INTENT",
            "constraints",
            acceptance,
            "non-goals",
            "open questions",
        ];
        assert!(
            missing_spec_draft_sections(names).0.is_empty(),
            "variant {acceptance:?} must satisfy required sections"
        );
    }
}

#[test]
fn a_declared_deferral_is_recorded_and_its_signal_field_is_mandatory() {
    // The author is the only party who knows which artifacts their draft owns,
    // so this is ground truth that cannot be recovered from round output. The
    // three states must stay distinguishable: not declared, declared-harmless,
    // and declared-load-bearing.
    let undeclared = validate_test_draft("---\nintent: Ship it\n---\n\n## intent\n\nShip it.\n");
    assert!(
        undeclared.deferral.is_none(),
        "a draft that declares nothing must record nothing, not a default"
    );

    let load_bearing = validate_test_draft(
        "---\nintent: Ship it\ndeferred_own_artifact: computer.* action inventory\n\
             acceptance_depends_on_deferred: true\n---\n\n## intent\n\nShip it.\n",
    );
    let deferral = load_bearing
        .deferral
        .expect("declared deferral is recorded");
    assert_eq!(deferral.artifact, "computer.* action inventory");
    assert!(deferral.acceptance_depends_on_it);

    let harmless = validate_test_draft(
        "---\nintent: Ship it\ndeferred_own_artifact: appendix of examples\n\
             acceptance_depends_on_deferred: false\n---\n\n## intent\n\nShip it.\n",
    );
    assert!(
        !harmless
            .deferral
            .expect("recorded")
            .acceptance_depends_on_it,
        "a deferral nothing asserts against must stay distinguishable from one that matters"
    );

    // Naming an artifact without answering the boolean is rejected: the boolean
    // IS the signal, and defaulting it would record a guess as an author answer.
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-deferral-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
            dir.join("draft.md"),
            "---\nintent: Ship it\ndeferred_own_artifact: the inventory\n---\n\n## intent\n\nShip it.\n",
        )
        .unwrap();
    let error = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None)
        .expect_err("a named artifact without its boolean must be rejected");
    assert!(
        error.contains("acceptance_depends_on_deferred"),
        "the rejection must name the missing field: {error}"
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn validation_only_is_normalized_and_unknown_front_matter_keys_refuse() {
    let validated = validate_test_draft(
            "---\nintent: Validate the plan\nvalidation_only: TRUE\n---\n\n## intent\n\nValidate the plan.\n",
        );
    assert!(validated.validation_only);
    assert_eq!(validated.sections["intent"].trim(), "Validate the plan.");

    let error = super::validate_spec_draft_snapshot_with_section_gate(
            std::path::PathBuf::from("draft.md"),
            b"---\nintent: Validate the plan\nfuture_flag: retained\n---\n\n## intent\n\nValidate the plan.\n".to_vec(),
            None,
            false,
        )
        .expect_err("the front matter vocabulary is closed");
    assert!(error.contains("unknown key \"future_flag\""), "{error}");
}

#[test]
fn append_only_front_matter_fences_every_slice_without_serializing() {
    let draft = validate_test_draft(
            "---\nintent: Record append-only audit rows\nappend_only_files: [mutations.toml, docs/audit.md]\n---\n\n## intent\n\nRecord append-only audit rows.\n\n## verification\n\nRun focused tests.\n",
        );
    let document = spec_document_from_draft(&draft);
    assert_eq!(
        document.append_only_files,
        vec!["mutations.toml", "docs/audit.md"]
    );

    let mut plan = append_only_test_plan();
    let paths = prefrontal_core::campaign::spec::include_append_only_file_fences(
        &mut plan,
        &document.append_only_files,
    )
    .unwrap();

    assert_eq!(paths, document.append_only_files);
    assert!(plan.slices.iter().all(|slice| paths
        .iter()
        .all(|path| slice.file_fence.iter().any(|fence| fence == path))));
    assert!(plan
        .slices
        .iter()
        .all(|slice| slice.dependencies.is_empty()));
    assert!(plan.shared_serialized_paths.is_empty());
    let append_fence = vec!["mutations.toml".to_string()];
    assert!(
        !super::CampaignService::spec_slice_fences_intersect_excluding_append_only(
            &append_fence,
            &append_fence,
            &paths,
        )
    );
    let validation =
        prefrontal_core::campaign::spec::validate_slice_plan_with_execution_and_append_only_files(
            &plan,
            prefrontal_core::campaign::spec::SpecPlanCaps::default(),
            prefrontal_core::campaign::spec::SpecSlicePlanExecution::Unserialized,
            &paths,
        );
    assert!(validation.valid, "{:?}", validation.rejection_reasons);
}

#[test]
fn verification_file_mentions_without_append_only_key_change_nothing() {
    let draft = validate_test_draft(
            "---\nintent: Verify the campaign\n---\n\n## intent\n\nVerify the campaign.\n\n## verification\n\nRun `scripts/rust-test-gate.sh`; inspect `crates/x/src/lib.rs` and `tests/spec_test.rs`.\n",
        );
    let document = spec_document_from_draft(&draft);
    let mut plan = append_only_test_plan();
    let original = plan.clone();

    let paths = prefrontal_core::campaign::spec::include_append_only_file_fences(
        &mut plan,
        &document.append_only_files,
    )
    .unwrap();

    assert!(paths.is_empty());
    assert_eq!(plan, original);
}

#[test]
fn mint_refuses_invalid_append_only_paths_by_name() {
    let plan = serde_json::json!({"slice_plan": append_only_test_plan()});
    for path in ["/absolute.toml", "../outside.toml", "scripts/*.sh"] {
        let outcome = prefrontal_core::campaign::mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                &plan,
                "test-mint",
                0,
                prefrontal_core::campaign::SpecPlanCaps::default(),
                prefrontal_core::campaign::SpecSlicePlanExecution::Unserialized,
                &[path.to_string()],
            );
        let prefrontal_core::campaign::MintSlicePlanOutcome::Rejected { rejection, .. } = outcome
        else {
            panic!("mint should reject {path:?}");
        };
        assert!(
            rejection.detail.contains("append_only_files"),
            "{}",
            rejection.detail
        );
        assert!(rejection.detail.contains(path), "{}", rejection.detail);
    }
}

#[test]
fn includes_front_matter_parses_repository_relative_yaml_paths_without_parent_traversal() {
    let validated = validate_test_draft(
            "---\nintent: Review the supplied sources\nincludes:\n  - docs/rulings.md\n  - 'design/five parts.md'\n---\n\n## intent\n\nReview the supplied sources.\n",
        );
    assert_eq!(
        validated.includes,
        vec!["docs/rulings.md", "design/five parts.md"]
    );

    let error = super::validate_spec_draft_snapshot_with_section_gate(
            std::path::PathBuf::from("draft.md"),
            b"---\nintent: Invalid include\nincludes:\n  - ../outside.md\n---\n\n## intent\n\nInvalid include.\n".to_vec(),
            None,
            false,
        )
        .expect_err("parent traversal is not repository-relative");
    assert!(error.contains("../outside.md"), "{error}");
}

#[test]
fn includes_front_matter_accepts_absolute_paths_for_submit_time_admission() {
    let validated = validate_test_draft(
            "---\nintent: Review sibling sources\nevidence: { include: [/workspace/sibling/contract.md] }\n---\n\n## intent\n\nReview sibling sources.\n",
        );
    assert_eq!(validated.includes, vec!["/workspace/sibling/contract.md"]);
}

#[test]
fn draft_root_parses_refire_escaped_path() {
    let root = if cfg!(windows) {
        r"\\?\C:\owner\project"
    } else {
        "/owner/project"
    };
    let quoted = serde_json::to_string(root).unwrap();
    let draft = format!(
        "---\nintent: Review the project\nroot: {quoted}\n---\n\n## intent\n\nReview the project.\n"
    );
    assert_eq!(validate_test_draft(&draft).root.as_deref(), Some(root));
}

#[test]
fn integration_ref_front_matter_is_parsed_without_freezing_a_commit() {
    let validated = validate_test_draft(
            "---\nintent: Dispatch from the integration branch\nintegration_ref: campaign/alert-channel\n---\n\n## intent\n\nDispatch from the integration branch.\n",
        );
    assert_eq!(
        validated.integration_ref.as_deref(),
        Some("campaign/alert-channel")
    );
}

#[test]
fn validation_only_front_matter_rejects_non_boolean_values() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-invalid-validation-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let draft = dir.join("draft.md");
    std::fs::write(
            &draft,
            "---\nintent: Validate the plan\nvalidation_only: maybe\n---\n\n## intent\n\nValidate the plan.\n",
        )
        .unwrap();
    let error = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None).unwrap_err();
    assert!(error.contains("validation_only must be true or false"));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn markdown_body_sections_survive_line_joining() {
    // Red-proof for the draft_invalid: 'intent must be non-empty' failure on real
    // drafts: the body join used a literal backslash-n, collapsing the markdown to
    // one line so no `## intent` heading was ever found.
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let draft = dir.join("draft.md");
    std::fs::write(
            &draft,
            "---\ntitle: \"Semantic ranking\"\ndate: 2026-07-19\nstatus: draft\nrigor_proposed: r2\n---\n\n## intent\n\nReplace the lexical ranking seam with embedding similarity.\n\n## constraints\n\n- Fail open to lexical.\n\n## open_questions\n\n- Is search-only the right v1 scope?\n",
        )
        .unwrap();
    let validated = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None)
        .expect("a filled markdown draft validates");
    assert_eq!(
        validated.sections["intent"].trim(),
        "Replace the lexical ranking seam with embedding similarity."
    );
    assert_eq!(
        validated.open_questions,
        vec!["Is search-only the right v1 scope?".to_string()]
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn spec_fire_does_not_read_question_prose_as_a_recorded_answer() {
    let question = concat!(
        "---\nintent: Report the chosen result\n---\n\n",
        "## constraints\n\n- Keep reports concise.\n\n",
        "## acceptance_sketch\n\n- The chosen result is visible.\n\n",
        "## non_goals\n\n- A new dashboard.\n\n",
        "## open_questions\n\n",
        "- Where should we show the answer: in the board or in the worker summary?",
    );
    let validate = |field: &str| {
        super::validate_spec_draft_snapshot_for_fire(
            "draft.md".into(),
            format!("{question}\n  {field}\n").into_bytes(),
            None,
            true,
        )
    };
    for field in [
        "Answer: Use the board.",
        "- **Answer**: Use the board.",
        "1. _Resolution_: Use the board.",
        "\"Ruling\"=Use the board.",
    ] {
        assert!(validate(field).is_ok(), "valid record field: {field}");
    }
    match validate("Answer: Unresolved") {
        Err(error) => assert!(
            error
                .message
                .contains("open_questions contains 1 live question"),
            "{error:?}"
        ),
        Ok(_) => panic!("spec fire accepted a question whose recorded answer is Unresolved"),
    }
}

#[test]
fn numbered_and_bullet_open_questions_split_and_fire_refuses_unanswered() {
    let validate = |questions: &str| {
        super::validate_spec_draft_snapshot_for_fire(
            "draft.md".into(),
            format!(
                concat!(
                    "---\nintent: Report the chosen result\n---\n\n",
                    "## constraints\n\n- Keep reports concise.\n\n",
                    "## acceptance_sketch\n\n- The chosen result is visible.\n\n",
                    "## non_goals\n\n- A new dashboard.\n\n",
                    "## open_questions\n\n{}\n",
                ),
                questions
            )
            .into_bytes(),
            None,
            true,
        )
    };
    // Control: two `-` questions, only the first answered. The gate refuses the second.
    let dash =
        "- Which store keeps the index?\n  answer: SQLite.\n- Should the cache survive restarts?";
    match validate(dash) {
        Err(error) => assert!(
            error
                .message
                .contains("open_questions contains 1 live question"),
            "{error:?}"
        ),
        Ok(_) => panic!("control: a `-` list with an unanswered question was accepted"),
    }
    // The same two questions as numbered, `*`, `+`, and `1)` lists.
    for (style, list) in [
        (
            "numbered-dot",
            "1. Which store keeps the index?\n   answer: SQLite.\n2. Should the cache survive restarts?",
        ),
        (
            "numbered-paren",
            "1) Which store keeps the index?\n   answer: SQLite.\n2) Should the cache survive restarts?",
        ),
        (
            "asterisk",
            "* Which store keeps the index?\n  answer: SQLite.\n* Should the cache survive restarts?",
        ),
        (
            "plus",
            "+ Which store keeps the index?\n  answer: SQLite.\n+ Should the cache survive restarts?",
        ),
    ] {
        let items = super::parse_open_question_list(list);
        assert_eq!(items.len(), 2, "{style}: expected two items, got {items:?}");
        let live = items
            .iter()
            .filter(|item| super::open_question_item_is_live(item))
            .count();
        assert_eq!(live, 1, "{style}: expected one live item, got {items:?}");
        match validate(list) {
            Err(error) => assert!(error.message.contains("live question"), "{style}: {error:?}"),
            Ok(_) => panic!("{style}: spec fire accepted an unanswered question"),
        }
        let mut document = prefrontal_core::campaign::SpecDocument::new();
        document
            .sections
            .insert("open_questions".into(), list.into());
        assert!(
            super::fold_spec_refire_open_questions("ct_r75", &mut document, 1, None).is_err(),
            "{style}: a refire without rulings must be refused while a question is live"
        );
    }
    // Every numbered question answered: the draft still fires.
    let answered =
        "1. Which store keeps the index?\n   answer: SQLite.\n2. Should the cache survive restarts?\n   answer: No.";
    assert!(
        validate(answered).is_ok(),
        "a fully answered numbered list must fire"
    );
}

#[test]
fn open_question_mixed_markers_and_nested_lines_parse_into_items() {
    // Mixed markers split at the list indentation.
    let mixed = "- First?\n* Second?\n+ Third?\n1. Fourth?\n2) Fifth?";
    let items = super::parse_open_question_list(mixed);
    assert_eq!(
        items,
        vec!["First?", "Second?", "Third?", "Fourth?", "Fifth?"],
        "mixed markers: {items:?}"
    );
    // Nested lines stay with their parent question.
    let nested = "- Which store keeps the index?\n  - kept on the same host\n  answer: SQLite.\n- Should the cache survive restarts?";
    let items = super::parse_open_question_list(nested);
    assert_eq!(items.len(), 2, "nested: {items:?}");
    assert!(
        items[0].contains("kept on the same host"),
        "nested: {items:?}"
    );
    assert!(
        !super::open_question_item_is_live(&items[0]),
        "nested: {items:?}"
    );
    assert!(
        super::open_question_item_is_live(&items[1]),
        "nested: {items:?}"
    );
    let numbered_nested = "1. Which store keeps the index?\n   - kept on the same host\n   answer: SQLite.\n2. Should the cache survive restarts?";
    let items = super::parse_open_question_list(numbered_nested);
    assert_eq!(items.len(), 2, "numbered nested: {items:?}");
    assert!(
        items[0].contains("kept on the same host"),
        "numbered nested: {items:?}"
    );
    // A marker line that names a decision field stays a continuation.
    let field_marker = "- Where should we show the answer?\n1. _Resolution_: Use the board.";
    let items = super::parse_open_question_list(field_marker);
    assert_eq!(items.len(), 1, "field marker: {items:?}");
    assert!(
        !super::open_question_item_is_live(&items[0]),
        "field marker: {items:?}"
    );
    // An answer under the second question does not resolve the first.
    let second_only = "1. First?\n2. Second?\n   answer: Decided.";
    let items = super::parse_open_question_list(second_only);
    assert_eq!(items.len(), 2, "second-only answer: {items:?}");
    assert!(
        super::open_question_item_is_live(&items[0]),
        "first: {items:?}"
    );
    assert!(
        !super::open_question_item_is_live(&items[1]),
        "second: {items:?}"
    );
}

#[test]
fn refire_open_questions_admission_distinguishes_prose_from_list_items() {
    let mut document = prefrontal_core::campaign::SpecDocument::new();
    for (body, needs_rulings) in [
        (
            "No outstanding design questions. Ask the head if a new decision arises.",
            false,
        ),
        ("1. Which route should the list use?", true),
    ] {
        document
            .sections
            .insert("open_questions".into(), body.into());
        assert_eq!(
            super::require_spec_refire_rulings_for_open_questions("ct_admission", &document, None)
                .is_err(),
            needs_rulings
        );
    }
}

#[test]
fn refire_rereads_a_lumped_numbered_section_with_the_new_parser() {
    // The shape the old `-`-only parser lumped into one item: two numbered
    // questions with only the first answered. No stored parse is reused; the
    // refire fold re-reads the section text, so the unanswered item is live.
    let list = "1. Which store keeps the index?\n   answer: SQLite.\n2. Should the cache survive restarts?";
    let items = super::parse_open_question_list(list);
    assert_eq!(items.len(), 2, "{items:?}");
    let mut document = prefrontal_core::campaign::SpecDocument::new();
    document
        .sections
        .insert("open_questions".into(), list.into());
    assert_eq!(super::spec_refire_live_open_questions(&document).len(), 1);
    assert!(
        super::fold_spec_refire_open_questions("ct_lumped", &mut document, 3, None).is_err(),
        "a lumped numbered section must demand rulings on refire"
    );
    let closed =
        super::fold_spec_refire_open_questions("ct_lumped", &mut document, 3, Some("Rulings."))
            .expect("rulings close the live item");
    assert_eq!(closed, 1);
    assert!(super::spec_refire_live_open_questions(&document).is_empty());
}

#[test]
fn draft_seed_carries_untouched_frame_sections_into_round_two_and_final_fold() {
    use prefrontal_core::campaign::SpecDocument;
    use std::collections::BTreeMap;

    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-seed-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
            dir.join("draft.md"),
            "---\nintent: Ship a complete frame\n---\n\n## glossary\n\n- Frame: an unchanged draft section.\n\n## design\n\nThe original design survives every content-only fold.\n\n## interfaces\n\n`POST /items` remains stable.\n\n## acceptance_criteria\n\n- An item is persisted.\n\n## non_goals\n\n- No bulk import.\n\n## open_assumptions\n\n- Storage is available.\n\n## implementation\n\nOriginal implementation details.\n",
        )
        .unwrap();
    let draft = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None).unwrap();
    let mut round_zero = SpecDocument::new();
    round_zero.sections = draft.sections;

    let mut round_one_fold = BTreeMap::new();
    round_one_fold.insert(
        "implementation".to_string(),
        "Round one details.".to_string(),
    );
    let round_two_panel_input = round_zero.accrete(&round_one_fold);
    for section in [
        "intent",
        "glossary",
        "design",
        "interfaces",
        "acceptance_criteria",
        "non_goals",
        "open_assumptions",
    ] {
        assert_eq!(
            round_two_panel_input.sections.get(section),
            round_zero.sections.get(section),
            "round two must receive the untouched {section} frame section verbatim"
        );
    }

    let mut round_two_fold = BTreeMap::new();
    round_two_fold.insert(
        "implementation".to_string(),
        "Round two details.".to_string(),
    );
    let final_document = round_two_panel_input.accrete(&round_two_fold);
    assert_eq!(
        final_document
            .sections
            .get("implementation")
            .map(String::as_str),
        Some("Round two details."),
        "a named fold supersedes its prior text instead of duplicating it"
    );
    assert_eq!(
        final_document.sections.get("glossary"),
        round_zero.sections.get("glossary")
    );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn multiline_open_question_keeps_continuation_until_next_bullet() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "alfonso-spec-draft-multiline-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
            dir.join("draft.md"),
            "---\nintent: Preserve multiline clarification questions\nopen_questions:\n  - Should the migration keep existing callers working\n    while a second host is reconnecting?\n  - Which fallback is safest?\n---\n",
        )
        .unwrap();
    let validated = validate_spec_draft(&dir.to_string_lossy(), "draft.md", None).unwrap();
    assert_eq!(
            validated.open_questions,
            vec![
                "Should the migration keep existing callers working\nwhile a second host is reconnecting?".to_string(),
                "Which fallback is safest?".to_string(),
            ]
        );
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn body_open_questions_ignore_placeholder_rules_and_frozen_appendix() {
    let validated = validate_test_draft(
        r#"---
intent: Avoid phantom clarifications
---

## open_questions

- None — all prior open questions were resolved.

---
# FROZEN CONVERGED SPEC (verbatim)

---
title: "Unified tool surface"
spec_id: SPEC-V049
"#,
    );

    assert!(validated.open_questions.is_empty());
    assert!(validated
        .sections
        .get("open_questions")
        .is_some_and(|section| section.contains("None")));
    assert!(!validated
        .sections
        .values()
        .any(|section| section.contains("FROZEN CONVERGED SPEC") || section.contains("SPEC-V049")));
}

#[test]
fn body_open_questions_keep_two_multiline_questions() {
    let validated = validate_test_draft(
        r#"---
intent: Preserve multiline clarification questions
---

## open_questions

- Should the migration keep existing callers working
  while a second host is reconnecting?
- Which fallback is safest
  when the host remains unavailable?
"#,
    );

    assert_eq!(
            validated.open_questions,
            vec![
                "Should the migration keep existing callers working\nwhile a second host is reconnecting?".to_string(),
                "Which fallback is safest\nwhen the host remains unavailable?".to_string(),
            ]
        );
}

#[test]
fn body_open_questions_keep_genuine_question_after_placeholder() {
    let validated = validate_test_draft(
        r#"---
intent: Keep genuine clarifications
---

## open_questions

- N/A — no migration question remains.
- Which fallback is safest?
"#,
    );

    assert_eq!(
        validated.open_questions,
        vec!["Which fallback is safest?".to_string()]
    );
}

#[test]
fn horizontal_rule_ends_open_question_continuation() {
    assert_eq!(
        super::parse_open_question_list("- Which fallback is safest?\n---\n# appendix"),
        vec!["Which fallback is safest?".to_string()]
    );
}

#[test]
fn appendix_is_not_added_to_prior_section() {
    let validated = validate_test_draft(
        r#"---
intent: Keep appendix content separate
---

## design

The design section remains bounded.

# appendix

Appendix details must not join the design section.
"#,
    );

    assert!(validated
        .sections
        .get("design")
        .is_some_and(|section| section.contains("remains bounded")));
    assert!(!validated
        .sections
        .values()
        .any(|section| section.contains("Appendix details")));
}

#[test]
fn refire_closure_leaves_no_live_question_for_the_fire_validator() {
    for item in [
        "- Which retry boundary applies?",
        "- Which retry boundary applies?\n  answer: TBD",
        "- Who owns cleanup?\n  ruling: pending owner decision",
        "- Is the old route retained?\n  answer: to be decided by the owner",
        "- Which store keeps the index?\n  **Ruling:** awaiting chair ruling",
    ] {
        let mut document = prefrontal_core::campaign::SpecDocument::new();
        document
            .sections
            .insert("open_questions".into(), item.into());
        assert_eq!(super::spec_refire_live_open_questions(&document).len(), 1);
        assert_eq!(
            super::fold_spec_refire_open_questions(
                "ct_refire",
                &mut document,
                17,
                Some("R1. Use five retries; the scheduler owns cleanup."),
            )
            .unwrap(),
            1
        );

        let closed = &document.sections["open_questions"];
        assert!(closed.contains("\n  ruling: closed by chair rulings (refire 17)\n"));
        let draft = format!(
            "---\nintent: Apply the chair's rulings\n---\n\n\
             ## constraints\n\n- Keep provenance.\n\n\
             ## acceptance_sketch\n\n- The assembled draft validates.\n\n\
             ## non_goals\n\n- No unrelated edits.\n\n\
             ## open_questions\n\n{closed}\n"
        );
        let still_live = super::spec_refire_live_open_questions(&document);
        let fired = super::validate_spec_draft_snapshot_for_fire(
            "draft.md".into(),
            draft.into_bytes(),
            None,
            true,
        );
        assert!(
            still_live.is_empty() && fired.is_ok(),
            "refire left a live question or fire refused the draft:\n{closed}\n{:?}",
            fired.err().map(|error| error.message)
        );
    }
}

#[test]
fn refire_leaves_inline_ruling_resolutions_intact() {
    let resolved = "- **D1. Defaults.** Resolved (R1): Keep the existing default.\n\
                    - **D2. Failures.** Resolved (R2, R3): Preserve both error states.\n\
                    - **D3. Progress.** Resolved (R4): Count completed jobs.\n\
                    - **D4.** Resolved (R3): Keep the retry action.";
    let mut document = prefrontal_core::campaign::SpecDocument::new();
    document
        .sections
        .insert("open_questions".into(), resolved.into());
    assert_eq!(
        super::fold_spec_refire_open_questions("ct_refire", &mut document, 2, Some("R5. New."))
            .unwrap(),
        0
    );
    assert_eq!(document.sections["open_questions"], resolved);
    assert!(super::open_question_item_live_reason(
        "Which default applies?\n  answer: Keep the existing default. (R1)"
    )
    .is_none());

    for item in [
        "**D1.** Resolved (R1):",
        "**D1.** Resolved (R1): TBD",
        "**D1.** Resolved (R1): To be decided by the owner.",
        "**D1.** Resolved (unknown): Keep the existing default.",
        "**D1.** Resolved (R1): Keep the existing default.\n  answer: pending",
        "**D1.** Should we write Resolved (R1): Keep the existing default?",
        "Does D1 need a decision?\n  Quoted example: Resolved (R1): Keep the default.",
    ] {
        assert!(
            super::open_question_item_live_reason(item).is_some(),
            "{item}"
        );
    }
}

#[test]
fn refire_closure_rejects_near_matches() {
    for line in [
        "ruling: closed by chair rulings",
        "ruling: closed by chair rulings (refire next)",
        "ruling: closed by chair rulings (refire +17)",
        "ruling: closed by chair rulings (refire 017)",
        "ruling: closed by chair rulings (refire 17).",
        "ruling: closed by chair rulings (refire 17), pending cleanup",
        "answer: closed by chair rulings (refire 17)",
    ] {
        let item = format!("Who owns cleanup?\n  answer: TBD\n  {line}");
        assert!(
            super::open_question_item_live_reason(&item).is_some(),
            "near match closed the question: {line}"
        );
    }
}

/// A dropped question lets the draft go on as if nothing were open.
#[test]
fn a_question_that_begins_with_none_is_a_question() {
    for question in [
        "None of the existing tables fits, which one do we change?",
        "None of these fits, which one?",
        "N/A for the old clients, or do they get the banner, too?",
        "None (or should the cache stay?)",
        "None of the listed owners has agreed yet",
    ] {
        for text in [question.to_owned(), format!("- {question}")] {
            assert_eq!(super::parse_open_question_list(&text), [question], "{text}");
            assert!(super::open_question_item_is_live(question), "{text}");
        }
    }
    for placeholder in [
        "None",
        "none.",
        "**None.**",
        "_None_",
        "None - decided above",
        "N/A — decided above",
        "n/a (see the rulings)",
        "None\nThe rulings answer everything",
    ] {
        for text in [placeholder.to_owned(), format!("- {placeholder}")] {
            assert!(super::parse_open_question_list(&text).is_empty(), "{text}");
        }
    }
}
