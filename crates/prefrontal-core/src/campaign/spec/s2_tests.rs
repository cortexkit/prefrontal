use super::*;

fn slice(id: &str, dependencies: &[&str], files: &[&str]) -> SpecSlice {
    SpecSlice {
        id: id.to_string(),
        acceptance_criteria: vec![format!("{id} is testable")],
        dependencies: dependencies
            .iter()
            .map(|value| (*value).to_string())
            .collect(),
        file_fence: files.iter().map(|value| (*value).to_string()).collect(),
    }
}

#[test]
fn finding_vocabulary_is_exact_and_countable() {
    assert_eq!(
        SPEC_FINDING_CATEGORIES
            .iter()
            .map(|category| category.token())
            .collect::<Vec<_>>(),
        vec![
            "substance_theater",
            "doneness",
            "scope_honesty",
            "coherence",
            "downstream_usability",
            "needs_evidence",
        ]
    );
    let reply = SpecMemberReply {
        unknown_fields: BTreeMap::new(),
        schema: SPEC_MEMBER_REPLY_SCHEMA_V1.to_string(),
        findings: vec![SpecFinding {
            id: None,
            category: SpecFindingCategory::Doneness,
            detail: "criterion is an adjective".to_string(),
            blocking: true,
            section: Some("acceptance_criteria".to_string()),
            evidence_need: None,
        }],
        proposed_sections: BTreeMap::new(),
        summary: "one finding".to_string(),
    };
    assert_eq!(reply.counts().doneness, 1);
    assert_eq!(reply.counts().blocking, 1);
}

#[test]
fn valid_plan_keeps_dependency_direction_and_interactions() {
    let plan = SpecSlicePlan {
        schema: 1,
        declared_slice_count: None,
        shared_serialized_paths: Vec::new(),
        slices: vec![
            slice("first", &[], &["src/first.rs"]),
            slice("second", &["first"], &["src/second.rs"]),
        ],
    };
    let validation = validate_slice_plan(&plan, SpecPlanCaps::default());
    assert!(validation.valid, "{}", validation.rejection_finding());
    assert_eq!(validation.interactions[0].dependency, true);
}

#[test]
fn draft_section_validation_normalizes_spelling_and_acceptance_aliases() {
    let names = [
        "INTENT",
        "constraints",
        "Acceptance Sketch",
        "non-goals",
        "open_questions",
        "glossary",
    ];
    let (missing_required, missing_recommended) = missing_spec_draft_sections(names);
    assert!(
        missing_required.is_empty(),
        "required sections: {missing_required:?}"
    );
    assert_eq!(
        missing_recommended,
        vec!["design", "interfaces", "open_assumptions"]
    );

    let names = [
        "intent",
        "constraints",
        "ACCEPTANCE-SKETCH",
        "non_goals",
        "open questions",
    ];
    let (missing_required, _) = missing_spec_draft_sections(names);
    assert!(
        missing_required.is_empty(),
        "spelling variants must satisfy the gate"
    );

    let names = [
        "intent",
        "constraints",
        "acceptance_criteria",
        "non-goals",
        "open_questions",
    ];
    let (missing_required, _) = missing_spec_draft_sections(names);
    assert!(
        missing_required.is_empty(),
        "acceptance_criteria is the compatibility alias"
    );
}

#[test]
fn draft_section_validation_names_every_missing_required_section() {
    let names = ["intent", "acceptance sketch", "non-goals", "open questions"];
    let (missing_required, missing_recommended) = missing_spec_draft_sections(names);
    assert_eq!(missing_required, vec!["constraints"]);
    assert_eq!(
        missing_recommended,
        vec!["glossary", "design", "interfaces", "open_assumptions"]
    );
}

#[test]
fn draft_shape_validation_crosses_front_matter_intent_and_section_phases() {
    let violations = spec_draft_shape_violations(
        false,
        "",
        ["acceptance sketch", "non-goals", "open questions"],
        Some("12"),
    );
    let refusal = format_spec_draft_shape_refusal(&violations);
    assert!(refusal.contains("front matter must start with ---"));
    assert!(refusal.contains("intent must be non-empty"));
    assert!(refusal.contains("## constraints"));
    assert!(refusal.contains("rounds_cap must be between 1 and 8"));
}

#[test]
fn draft_shape_refusal_names_grammar_and_scaffolder() {
    let refusal = format_spec_draft_shape_refusal(&["intent must be non-empty".to_string()]);
    assert!(refusal.contains(SPEC_DRAFT_SECTION_GRAMMAR));
    assert!(refusal.contains("Front matter is required"));
    assert!(refusal.contains("work(action=\"spec\", draft=\"<absolute path>\")"));
}

#[test]
fn aggregator_reply_tolerates_unknown_fields_echoed_from_the_prompt() {
    // The continuation prompt ends with a ROUND block, and a model may echo it as an
    // extra top-level field; deny_unknown_fields would turn that echo into a dead
    // campaign. Extra fields carry no authority (the fold enforces section completeness
    // semantically), so the decode must tolerate them.
    let reply: SpecAggregatorReply = serde_json::from_str(
        r#"{
            "schema": "spec-aggregator-reply-v1",
                "unrevised_sections": {"glossary": "carried"},
            "findings": [],
            "slice_plan": null,
            "summary": "carried forward",
            "round": 1
        }"#,
    )
    .expect("an echoed prompt field must not kill the reply");
    assert_eq!(reply.summary, "carried forward");
    reply.validate().expect("reply is otherwise valid");
    // Tolerated AND recorded: the unknown name must be visible on the parsed
    // reply so shape drift is greppable from round records without a dead campaign.
    assert_eq!(reply.unknown_field_names(), vec!["round".to_string()]);
}

#[test]
fn accepted_section_round_fold_is_newest_wins_and_carries_unrevised_sections() {
    // If this fold is reversed, the refire draft regresses revised intent;
    // if it replaces rather than accretes maps, the retained fence disappears.
    let first = BTreeMap::from([
        ("intent".to_string(), "original intent".to_string()),
        ("file_fence".to_string(), "src/retained.rs".to_string()),
    ]);
    let second = BTreeMap::from([("intent".to_string(), "revised intent".to_string())]);
    let folded = SpecDocument::from_accepted_section_rounds([&first, &second]);
    assert_eq!(
        folded.sections.get("intent"),
        Some(&"revised intent".to_string())
    );
    assert_eq!(
        folded.sections.get("file_fence"),
        Some(&"src/retained.rs".to_string())
    );
}
#[test]
fn normative_ruling_tickets_a_settled_section_for_a_conforming_revision() {
    let mut document = SpecDocument::new();
    document.sections.insert(
        "constraints".to_string(),
        "The default limit is 1 MiB.".to_string(),
    );
    let revised = BTreeMap::from([(
        "constraints".to_string(),
        "The default limit is 4 MiB.".to_string(),
    )]);
    let rulings = vec![SpecNormativeRuling {
        id: "cl-4mib".to_string(),
        question: "What default must the constraints section set for the limit?".to_string(),
        answer: "Use a 4 MiB default.".to_string(),
        round_index: Some(12),
        recorded_at_ms: Some(1200),
        cited_sections: None,
    }];
    let tickets = normative_ruling_ticketed_sections(&rulings, &document.sections);
    assert_eq!(tickets, BTreeSet::from(["constraints".to_string()]));

    let without_ruling_ticket = document.accrete_guarded(&revised, &[], Some(&[]));
    assert_eq!(
        without_ruling_ticket.document.sections["constraints"], "The default limit is 1 MiB.",
        "stripping the ruling ticket must leave the settled section suppressed"
    );
    assert_eq!(without_ruling_ticket.suppressed, vec!["constraints"]);

    let fold = document.accrete_guarded_ticketed(&revised, &[], Some(&[]), &tickets);
    assert_eq!(
        fold.document.sections["constraints"], "The default limit is 4 MiB.",
        "a ruling-conforming replacement must pass the append guard as ticketed"
    );
    assert!(fold.suppressed.is_empty());
}

#[test]
fn uncitable_ruling_mints_no_indictment() {
    let sections = BTreeMap::from([(
        "constraints".to_string(),
        "The upload limit is four mebibytes.".to_string(),
    )]);
    let rulings = vec![SpecNormativeRuling {
        id: "ruling-80".to_string(),
        question: String::new(),
        answer: "Use exponential retry backoff.".to_string(),
        round_index: Some(12),
        recorded_at_ms: Some(1200),
        cited_sections: Some(BTreeSet::new()),
    }];

    let assessment = assess_normative_ruling_citations(&rulings, &sections);
    assert!(assessment.ticketed_sections.is_empty());
    assert!(assessment.actionable.is_empty());
    assert!(assessment.suspect.is_empty());
}

#[test]
fn mis_cited_ruling_mints_no_indictment_and_is_suspect() {
    let sections = BTreeMap::from([(
        "acceptance_criteria".to_string(),
        "The upload succeeds for a four mebibyte artifact.".to_string(),
    )]);
    let rulings = vec![SpecNormativeRuling {
        id: "ruling-106".to_string(),
        question: String::new(),
        answer: "Rewrite acceptance_criteria so websocket retries use exponential backoff."
            .to_string(),
        round_index: Some(12),
        recorded_at_ms: Some(1200),
        cited_sections: None,
    }];

    let assessment = assess_normative_ruling_citations(&rulings, &sections);
    assert!(
        assessment.ticketed_sections.is_empty(),
        "dropping the vocabulary-overlap fence would authorize editing correct upload text"
    );
    assert_eq!(
        assessment.suspect,
        vec![SpecRulingSectionCitation {
            ruling_id: "ruling-106".to_string(),
            round_index: Some(12),
            section: "acceptance_criteria".to_string(),
        }]
    );
}
