use super::*;
use prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;

fn lineage() -> (ScratchDir, AlfonsoCoreStore, Connection) {
    let scratch = ScratchDir::new("spec-refire-lineage");
    let db = scratch.path().join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("refire-lineage", db.to_string_lossy())).unwrap();
    let conn = Connection::open(db).unwrap();
    for (id, parent, created_at) in [
        ("ct_root", None, 10),
        ("ct_mid", Some("ct_root"), 20),
        ("ct_view", Some("ct_mid"), 30),
    ] {
        SpecCampaignFixture {
            campaign_id: id.into(),
            caller_kind: "primary".into(),
            caller_session: None,
            caller_directory: scratch.path().to_string_lossy().into_owned(),
            prompt_json: parent
                .map_or_else(|| "{}".into(), |id| json!({"refiredFrom": id}).to_string()),
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None,
            caller_identity: None,
        }
        .seed(&store, created_at)
        .unwrap();
        conn.execute(
            "UPDATE campaign SET refired_from=?2 WHERE campaign_id=?1",
            rusqlite::params![id, parent],
        )
        .unwrap();
    }
    (scratch, store, conn)
}

fn record(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    kind: SpecDecisionKind,
    trigger: &str,
    payload: &str,
    created_at_ms: i64,
) {
    store
        .insert_spec_decision(&InsertSpecDecisionInput {
            campaign_id: campaign_id.into(),
            round_index: 1,
            kind,
            verdict: None,
            trigger: Some(trigger.into()),
            trajectory_json: "[]".into(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".into(),
            section_citations_json: "[]".into(),
            payload_text: payload.into(),
            actor: "chair".into(),
            created_at_ms,
        })
        .unwrap();
}

fn supply(store: &AlfonsoCoreStore, id: &str, body: &str, created_at: i64) {
    record(
        store,
        id,
        SpecDecisionKind::SuppliedRuling,
        r#"{"provenance":"supplied_file"}"#,
        body,
        created_at,
    );
}

#[test]
fn refire_fold_with_slice_subheadings_keeps_sections_for_a_structured_span() {
    let (scratch, store, _conn) = lineage();
    let mut root = store.get_campaign("ct_root").unwrap().unwrap();
    let source_path = scratch.path().join("source.md");
    root.spec_draft_path = Some(source_path.to_string_lossy().into_owned());

    let mut document = SpecDocument::new();
    document.sections = BTreeMap::from([
        ("intent".to_string(), "Keep the draft complete.".to_string()),
        (
            "constraints".to_string(),
            "Keep the existing interface.".to_string(),
        ),
        (
            "acceptance_sketch".to_string(),
            "## S1: catalog refresh\n\n- The old slice check runs.\n\n## S2\n\n- The second slice check runs.\n\n```markdown\n## fenced heading remains code\n```\n\n# S3: summary\n\nKeep this too."
                .to_string(),
        ),
        ("non_goals".to_string(), "No unrelated edits.".to_string()),
        ("open_questions".to_string(), "None.".to_string()),
    ]);
    let aggregator_input = render_spec_fold_sections("Current fold", &document.sections, |_| true);
    assert!(
        aggregator_input.contains("### S1: catalog refresh")
            && aggregator_input.contains("```markdown\n## fenced heading remains code\n```"),
        "aggregator input must nest body headings without rewriting fenced code"
    );
    let rulings = "R1. Correct the first acceptance check.\n\n```replace-span\n{\"section\":\"acceptance_sketch\",\"old\":\"The old slice check runs.\",\"new\":\"The revised slice check runs.\"}\n```";
    let assembled = assemble_spec_refire_draft(
        &scratch.path().to_string_lossy(),
        &root,
        "ct_root",
        1,
        1,
        &document,
        Some(rulings),
        false,
        None,
        None,
        &[],
        &Default::default(),
    )
    .unwrap();

    let validated = validate_spec_draft_snapshot_for_fire(
        source_path,
        assembled.body.as_bytes().to_vec(),
        None,
        true,
    )
    .expect("slice sub-headings inside acceptance_sketch must not hide a required section");
    for section in SPEC_DRAFT_REQUIRED_SECTIONS {
        assert!(
            validated.sections.contains_key(*section),
            "refire lost required section {section}: {:?}",
            validated.sections.keys().collect::<Vec<_>>()
        );
    }
    assert!(
        assembled.body.contains("### S1: catalog refresh")
            && assembled.body.contains("### S2")
            && assembled.body.contains("### S3: summary")
            && assembled
                .body
                .contains("```markdown\n## fenced heading remains code\n```"),
        "the fold writer must demote slice sub-headings below section level:\n{}",
        assembled.body
    );

    let supplied = spec_document_from_draft(&validated);
    let applied = spec_ruling_plan(&supplied)
        .expect("the structured span ruling must decode")
        .apply(&supplied);
    assert!(
        applied.sections["acceptance_sketch"].contains("The revised slice check runs."),
        "the structured span must apply after the refire round trip"
    );
    assert_eq!(
        applied.sections.len(),
        6,
        "five draft sections plus rulings"
    );
}

#[test]
fn legacy_unnested_slice_headings_survive_direct_validation_and_overlay() {
    // Legacy stored folds may contain slice headings at the same level as draft
    // sections. This draft deliberately bypasses every fold renderer so the splitter
    // is tested alone.
    let legacy = "---\nintent: Preserve the legacy fold\n---\n\n## intent\n\nPreserve the legacy fold.\n\n## constraints\n\nKeep the public contract.\n\n## acceptance_sketch\n\n## S1\n\n- The first legacy slice passes.\n\n## S1: detailed criteria\n\n- The detailed legacy slice also passes.\n\n## non_goals\n\nNo unrelated edits.\n\n## open_questions\n\nNone.\n";
    let validated = validate_spec_draft_snapshot_for_fire(
        PathBuf::from("legacy-fold.md"),
        legacy.as_bytes().to_vec(),
        None,
        true,
    )
    .expect("direct validation must retain acceptance_sketch in a legacy unnested fold");
    for section in SPEC_DRAFT_REQUIRED_SECTIONS {
        assert!(
            validated.sections.contains_key(*section),
            "missing {section}"
        );
    }
    let acceptance = &validated.sections["acceptance_sketch"];
    assert!(acceptance.contains("## S1\n\n- The first legacy slice passes."));
    assert!(acceptance.contains("## S1: detailed criteria"));
    assert!(!validated.sections.contains_key("s1"));
    assert!(!validated.sections.contains_key("s1__detailed_criteria"));

    let scratch = ScratchDir::new("spec-refire-legacy-unnested-fold");
    let path = scratch.path().join("legacy.md");
    std::fs::write(&path, legacy).unwrap();
    let mut source = SpecDocument::new();
    source.sections = SPEC_DRAFT_REQUIRED_SECTIONS
        .iter()
        .map(|section| ((*section).to_string(), "Old body.".to_string()))
        .collect();
    let (overlaid, _) = spec_refire_edited_sections(
        &scratch.path().to_string_lossy(),
        &[],
        &path.to_string_lossy(),
        &source,
    )
    .expect("the refire overlay must accept the same legacy fold without demotion");
    for section in SPEC_DRAFT_REQUIRED_SECTIONS {
        assert!(overlaid.contains_key(*section), "overlay missing {section}");
    }
    assert!(overlaid["acceptance_sketch"].contains("## S1\n\n- The first legacy slice passes."));
    assert!(overlaid["acceptance_sketch"].contains("## S1: detailed criteria"));
}

#[test]
fn edited_refire_uses_the_same_known_heading_splitter_and_keeps_custom_sections() {
    let scratch = ScratchDir::new("spec-refire-known-headings");
    let path = scratch.path().join("edited.md");
    let text = "---\nintent: Keep every stored section\n---\n\n## intent\n\nKeep every stored section.\n\n## constraints\n\nKeep the public contract.\n\n## acceptance_sketch\n\n## S1: edited span\n\n- Preserve this body.\n\n## non_goals\n\nNo unrelated edits.\n\n## open_questions\n\nNone.\n\n## delivery_contract\n\nCustom source sections survive.  \n";
    std::fs::write(&path, text).unwrap();
    let mut source = SpecDocument::new();
    source.sections = BTreeMap::from([
        ("intent".to_string(), "Old intent.".to_string()),
        ("constraints".to_string(), "Old constraints.".to_string()),
        (
            "acceptance_sketch".to_string(),
            "Old acceptance.".to_string(),
        ),
        ("non_goals".to_string(), "Old non-goals.".to_string()),
        ("open_questions".to_string(), "None.".to_string()),
        (
            "delivery_contract".to_string(),
            "Old custom section.".to_string(),
        ),
    ]);

    let (sections, _) = spec_refire_edited_sections(
        &scratch.path().to_string_lossy(),
        &[],
        &path.to_string_lossy(),
        &source,
    )
    .expect("an unknown slice heading stays inside acceptance while stored custom keys stay known");
    assert_eq!(sections.len(), 6);
    assert!(sections["acceptance_sketch"].contains("## S1: edited span\n\n- Preserve this body."));
    assert_eq!(
        sections["delivery_contract"],
        "\nCustom source sections survive.  \n"
    );
}

#[test]
fn labelled_corrected_rulings_keep_preceding_prose_as_context() {
    let preamble = "Corrected rulings for `design`.\n\n1. Keep the public contract.";
    let rulings =
        format!("### recorded supplied ruling 1\n\n{preamble}\n\nR24. Preserve the entry point.");
    let (items, owner_context) = spec_ruling_items_and_context(&rulings);
    assert_eq!(
        items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        ["R24"]
    );
    assert_eq!(owner_context.as_deref(), Some(preamble));
    assert_eq!(items[0].text, "R24. Preserve the entry point.");
}

#[test]
fn fresh_rulings_replace_unlabelled_refire_guidance_but_not_older_authority() {
    let (_scratch, store, _conn) = lineage();
    supply(&store, "ct_root", "Retry the earlier route.", 15);
    supply(
        &store,
        "ct_root",
        "R2. Preserve the earlier API contract.",
        16,
    );
    record(
        &store,
        "ct_mid",
        SpecDecisionKind::OwnerAnswer,
        "owner_loop",
        "Retain the owner's recorded direction.",
        21,
    );
    supply(
        &store,
        "ct_mid",
        "Corrected guidance for the new refire.",
        22,
    );
    let source = store.get_campaign("ct_mid").unwrap().unwrap();
    let answers = spec_lineage_decisions(&store, &source, None)
        .unwrap()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let fresh = answers.last().unwrap();
    let scoped =
        spec_refire_rulings_for_launch(&answers, "ct_mid", &[(fresh.round_index, fresh.seq)])
            .unwrap()
            .body
            .unwrap();
    assert!(!scoped.contains("Retry the earlier route."), "{scoped}");
    assert!(
        scoped.contains("R2. Preserve the earlier API contract."),
        "{scoped}"
    );
    assert!(
        scoped.contains("Retain the owner's recorded direction."),
        "{scoped}"
    );
    assert!(
        scoped.contains("Corrected guidance for the new refire."),
        "{scoped}"
    );
    let retry = spec_refire_rulings_for_launch(&answers, "ct_mid", &[])
        .unwrap()
        .body
        .unwrap();
    assert!(retry.contains("Retry the earlier route."), "{retry}");
}

#[test]
fn withdrawal_view_only_reads_successors_when_the_lineage_has_withdrawals() {
    let (_scratch, store, conn) = lineage();
    supply(
        &store,
        "ct_root",
        "R1. Keep the public API synchronous.",
        15,
    );
    supply(&store, "ct_mid", "R2. Update the documentation.", 25);

    let view = |id| spec_ruling_withdrawal_view(&store, id).unwrap();
    let before = store.connection_access_call_count();
    assert_eq!(view("ct_view"), json!([]));
    assert_eq!(
        store.connection_access_call_count() - before,
        6,
        "only three campaign records and their three ledgers are read"
    );

    record(
        &store,
        "ct_root",
        SpecDecisionKind::Override,
        SPEC_RULING_WITHDRAWAL_TRIGGER,
        r#"["R1"]"#,
        16,
    );
    let expected = json!([{
        "rulingId": "R1", "status": "withdrawn", "withdrawnBy": "chair",
        "withdrawnAtMs": 16, "campaignId": "ct_root",
    }]);
    for id in ["ct_mid", "ct_view"] {
        assert_eq!(view(id), expected);
    }
    conn.execute("DELETE FROM campaign WHERE campaign_id='ct_view'", [])
        .unwrap();
    assert_eq!(view("ct_view"), expected);
    conn.execute(
        "INSERT INTO spec_ruling_application(campaign_id,outcome,applied_sections_json,reason,created_at_ms)
         VALUES('ct_mid','fallback','[]','refused',22)",
        [],
    )
    .unwrap();
    assert_eq!(view("ct_view"), json!([]));
    assert_eq!(view("ct_mid"), expected);
}

#[test]
fn refire_lineage_walks_share_successors_but_read_new_rulings() {
    let (_scratch, store, _conn) = lineage();
    supply(&store, "ct_root", "First ruling", 15);
    let source = store.get_campaign("ct_mid").unwrap().unwrap();
    let mut successors = None;
    let mut read = || {
        let before = store.connection_access_call_count();
        let rulings = spec_lineage_decisions_with(
            &store,
            &source,
            None,
            SpecLineageProjection::Refire(&mut successors),
        )
        .unwrap()
        .into_iter()
        .flatten()
        .map(|decision| decision.payload_text)
        .collect::<Vec<_>>();
        (rulings, store.connection_access_call_count() - before)
    };

    assert_eq!(read(), (vec!["First ruling".to_owned()], 4));
    supply(&store, "ct_mid", "New ruling", 40);
    for _ in 0..2 {
        assert_eq!(
            read(),
            (vec!["First ruling".to_owned(), "New ruling".to_owned()], 3)
        );
    }
    assert!(successors.unwrap().contains_key("ct_mid"));
}

/// A ruling whose refire never took effect is still stored, but it binds nobody. When
/// the owner sends it again, it must be recorded again.
#[test]
fn a_ruling_sent_again_after_its_refire_failed_is_recorded_again() {
    let (_scratch, store, conn) = lineage();
    let source = store.get_campaign("ct_mid").unwrap().unwrap();
    let ruling = "R5. Keep the public contract.";
    record(
        &store,
        "ct_mid",
        SpecDecisionKind::SuppliedRuling,
        r#"{"source_path":"work prompt","provenance":"supplied_file"}"#,
        ruling,
        25,
    );
    let sent_again = || {
        let mut ledger = SpecRefireLedger::load(&store, &source).unwrap();
        ledger.supply("work prompt", ruling.into(), false);
        ledger.added().len()
    };
    assert_eq!(sent_again(), 0, "a ruling that counts is kept once");
    conn.execute(
        "INSERT INTO spec_ruling_application(campaign_id,outcome,applied_sections_json,reason,created_at_ms)
         VALUES('ct_view','fallback','[]','refused',31)",
        [],
    )
    .unwrap();
    assert_eq!(sent_again(), 1);
}
