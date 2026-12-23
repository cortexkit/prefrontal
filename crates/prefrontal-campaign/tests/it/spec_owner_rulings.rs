use prefrontal_campaign::spec::runtime::{
    parse_spec_ruling_file_parts, spec_refire_ruling_repeats_line, spec_refire_rulings,
    spec_ruling_application_prompt_for_plan, spec_ruling_items, spec_ruling_plan,
    SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION, SPEC_RULING_WITHDRAWAL_TRIGGER,
};
use prefrontal_campaign::spec::SPEC_REFIRE_RULINGS_SECTION;
use prefrontal_core::campaign::spec::SpecDocument;
use prefrontal_core_store::{SpecDecisionKind, SpecDecisionRecord};
use serde_json::json;

fn record(seq: i64, kind: SpecDecisionKind, payload_text: String) -> SpecDecisionRecord {
    SpecDecisionRecord {
        campaign_id: "ct_source".into(),
        round_index: 1,
        seq,
        kind,
        edition: format!("{seq:016}"),
        verdict: None,
        trigger: None,
        trajectory_json: "[]".into(),
        novelty_rate: None,
        chair_supply_ids_json: "[]".into(),
        section_citations_json: "[]".into(),
        payload_text,
        actor: "campaign_owner".into(),
        created_at_ms: 1_000 + seq,
    }
}

fn answer(seq: i64, text: &str) -> SpecDecisionRecord {
    record(
        seq,
        SpecDecisionKind::OwnerAnswer,
        json!({
            "decision": "park",
            "answer": format!("park for chair rulings. {text}"),
            "ruling_text": text,
        })
        .to_string(),
    )
}

fn supplied(seq: i64, text: &str) -> SpecDecisionRecord {
    record(seq, SpecDecisionKind::SuppliedRuling, text.into())
}

fn withdraw(seq: i64, id: &str) -> SpecDecisionRecord {
    let mut row = record(seq, SpecDecisionKind::Override, json!([id]).to_string());
    row.trigger = Some(SPEC_RULING_WITHDRAWAL_TRIGGER.into());
    row
}

fn document_with_rulings(ruling: &str) -> SpecDocument {
    let mut document = SpecDocument::new();
    for section in [
        "intent",
        "constraints",
        "acceptance_sketch",
        "non_goals",
        "open_questions",
    ] {
        document
            .sections
            .insert(section.into(), format!("The {section} of the draft."));
    }
    document.sections.insert(SPEC_REFIRE_RULINGS_SECTION.into(), format!(
        "The following chair rulings are normative and override conflicting earlier text.\n\n<!-- spec-refire-ledger-projection:v1 -->\n\n### recorded supplied ruling 1\n\nCampaign `ct_source`, round 6, decision sequence 0 (source: supplied_file):\n\n{ruling}"
    ));
    document
}

#[test]
fn refire_preamble_is_context_not_a_selected_ruling() {
    let preamble = "The reviewer approved part B on Tuesday. Fold and mint now.";
    let parts = parse_spec_ruling_file_parts(
        &format!("---\nrounds: 0\n---\n\n{preamble}\n\n#### R1. Replace the old ruling.\nUse the new ruling text."),
        "prompt.md",
    )
    .unwrap();
    assert_eq!(parts.rounds, Some(0));

    let items = spec_ruling_items(&parts.body);
    assert_eq!(
        items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        ["R1"]
    );
    let document = document_with_rulings(&parts.body);
    let plan = spec_ruling_plan(&document).unwrap();
    assert_eq!(plan.ordinary_ids, ["R1"]);
    let prompt = spec_ruling_application_prompt_for_plan(&document, &plan).unwrap();
    assert!(
        prompt.contains(&format!(
            "OWNER CONTEXT (the owner's background, verbatim; not a ruling, so it takes no disposition):\n{preamble}"
        )),
        "{prompt}"
    );
    assert!(
        !prompt.contains(
            "Required ruling_dispositions keys (JSON array): [\"owner-guidance\",\"R1\"]"
        ),
        "{prompt}"
    );

    let repeats =
        spec_refire_ruling_repeats_line(&[supplied(1, "R1. The old ruling.")], &items).unwrap();
    assert_eq!(
        repeats,
        "rulings already recorded: R1 replaced by the new text."
    );

    let unheaded = document_with_rulings(preamble);
    let unheaded_plan = spec_ruling_plan(&unheaded).unwrap();
    assert_eq!(unheaded_plan.ordinary_ids, ["owner-guidance"]);
    assert_eq!(unheaded_plan.ordinary, preamble);
}

#[test]
fn standalone_chair_rulings_header_is_not_owner_guidance() {
    let parts = parse_spec_ruling_file_parts(
        "---\nrounds: 0\n---\n\n#### R1. Replace the old ruling.\nUse the new ruling text.",
        "prompt.md",
    )
    .unwrap();
    assert_eq!(
        parts.body,
        "#### R1. Replace the old ruling.\nUse the new ruling text."
    );

    for outside in ["Chair rulings:\n\n", " \n\n"] {
        let body = format!("{outside}{}", parts.body);
        let document = document_with_rulings(&body);
        let plan = spec_ruling_plan(&document).unwrap();
        assert_eq!(plan.ordinary_ids, ["R1"]);
        let prompt = spec_ruling_application_prompt_for_plan(&document, &plan).unwrap();
        assert!(!prompt.contains("OWNER CONTEXT ("), "{prompt}");
    }

    let projected = format!(
        "### recorded owner answer 1\n\nCampaign `ct_old`, round 0, decision sequence 0 (source: owner_loop):\n\nChair rulings:\n\n### recorded supplied ruling 2\n\nCampaign `ct_source`, round 0, decision sequence 1 (source: supplied_file):\n\n{}",
        parts.body
    );
    let items = spec_ruling_items(&projected);
    assert_eq!(
        items
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        ["R1"]
    );
    let document = document_with_rulings(&projected);
    let plan = spec_ruling_plan(&document).unwrap();
    assert_eq!(plan.ordinary_ids, ["R1"]);
    let prompt = spec_ruling_application_prompt_for_plan(&document, &plan).unwrap();
    assert!(!prompt.contains("OWNER CONTEXT ("), "{prompt}");
    assert_eq!(spec_ruling_items("Chair rulings:"), Vec::new());
    assert_eq!(spec_ruling_items(" \n\n"), Vec::new());
}

#[test]
fn two_numbered_owner_answers_both_reach_the_refire_rulings() {
    let first = answer(
        1,
        "1. Store sessions in Postgres, not Redis.\n2. Keep the public API synchronous.",
    );
    let mut second = answer(1, "1. Retry failed uploads three times with backoff.");
    second.campaign_id = "ct_successor".into();
    let rulings = spec_refire_rulings(None, &[first, second]).unwrap();
    assert_eq!(rulings.counts.items, 3);
    let body = rulings.body.unwrap();
    assert!(body.contains("Store sessions in Postgres"), "{body}");
    assert!(body.contains("Keep the public API synchronous"), "{body}");
    assert!(body.contains("Retry failed uploads"), "{body}");
    let plan = spec_ruling_plan(&document_with_rulings(&body)).unwrap();
    assert_eq!(plan.ordinary_ids.len(), 3, "{:?}", plan.ordinary_ids);
}

#[test]
fn numbered_answer_does_not_replace_rulings_from_a_file() {
    let file = supplied(1, "R1. Store sessions in Postgres, not Redis.\nR2. Keep the public API synchronous.\nR3. Log every refusal with its code.");
    let answer = answer(
        2,
        "1. Retry failed uploads three times with backoff.\n2. Cap one upload at 50 MB.",
    );
    let rulings = spec_refire_rulings(None, &[file, answer]).unwrap();
    assert_eq!(rulings.counts.items, 5);
    let body = rulings.body.unwrap();
    assert_eq!(spec_ruling_items(&body).len(), 5, "{body}");
    assert!(body.contains("R1. Store sessions in Postgres"), "{body}");
    assert!(
        body.contains("R2. Keep the public API synchronous"),
        "{body}"
    );
}

#[test]
fn restarted_explicit_labels_are_local_to_answers_and_answer_time_projections() {
    let first = answer(1, "Ruling 1: Keep the public API synchronous.");
    let mut second = supplied(2, "R1. Retry failed uploads three times with backoff.");
    second.trigger = Some(json!({"provenance": "answer_time"}).to_string());
    let body = spec_refire_rulings(None, &[first, second])
        .unwrap()
        .body
        .unwrap();
    assert_eq!(spec_ruling_items(&body).len(), 2, "{body}");
    assert!(body.contains("Keep the public API synchronous"), "{body}");
    assert!(body.contains("Retry failed uploads"), "{body}");
}

#[test]
fn explicit_supersession_only_removes_a_unique_earlier_target() {
    let first = supplied(
        1,
        "R3. Retry without backoff.\nR4. Keep timeouts configurable.",
    );
    let correction = answer(3, "R9. Upload retries (supersedes R3): Retry with backoff.");
    let body = spec_refire_rulings(
        None,
        &[
            first.clone(),
            correction.clone(),
            answer(4, "R3. A later unrelated rule."),
        ],
    )
    .unwrap()
    .body
    .unwrap();
    assert!(!body.contains("Retry without backoff"), "{body}");
    assert!(body.contains("Keep timeouts configurable"), "{body}");
    assert!(body.contains("Retry with backoff"), "{body}");
    assert!(body.contains("A later unrelated rule"), "{body}");

    let second = answer(2, "Ruling 3: Keep all retries observable.");
    let body = spec_refire_rulings(None, &[first, second, correction])
        .unwrap()
        .body
        .unwrap();
    assert!(body.contains("Retry without backoff"), "{body}");
    assert!(body.contains("Keep all retries observable"), "{body}");
}

#[test]
fn withdrawal_can_name_one_record_but_does_not_choose_between_bare_aliases() {
    let file = supplied(1, "R1. Keep the public API synchronous.");
    let owner = answer(
        2,
        "1. Retry failed uploads three times with backoff.\n2. Cap each upload at 50 MB.",
    );
    let body = spec_refire_rulings(None, &[file.clone(), owner.clone(), withdraw(3, "R1")])
        .unwrap()
        .body
        .unwrap();
    assert_eq!(spec_ruling_items(&body).len(), 3, "{body}");
    let owner_key = spec_ruling_items(&body)
        .into_iter()
        .find(|item| item.text.contains("Retry failed uploads"))
        .unwrap()
        .id;
    let body = spec_refire_rulings(None, &[file, owner.clone(), withdraw(3, &owner_key)])
        .unwrap()
        .body
        .unwrap();
    assert!(body.contains("Keep the public API synchronous"), "{body}");
    assert!(!body.contains("Retry failed uploads"), "{body}");
    assert!(body.contains("Cap each upload"), "{body}");
    let body = spec_refire_rulings(None, &[owner, withdraw(3, "R1")])
        .unwrap()
        .body
        .unwrap();
    assert!(!body.contains("Retry failed uploads"), "{body}");
    assert!(body.contains("Cap each upload"), "{body}");
}

#[test]
fn a_future_restarted_number_does_not_restore_a_withdrawn_ruling() {
    let rows = [
        supplied(1, "R1. Keep the public API synchronous."),
        withdraw(2, "R1"),
        answer(3, "1. Retry failed uploads three times with backoff."),
    ];
    let body = spec_refire_rulings(None, &rows).unwrap().body.unwrap();
    assert!(!body.contains("Keep the public API synchronous"), "{body}");
    assert!(body.contains("Retry failed uploads"), "{body}");
}

#[test]
fn single_design_ruling_is_folded_even_with_a_slice_plan_request() {
    let ruling = "Ruling on finding-1 (planting before the seed list's first load): a planting never starts with a guessed soil type. Until the seed list has completed one successful load since the planner opened, a bed, pot or greenhouse planting waits for that load for at most 20 seconds, then is refused with code `seed_list_unavailable`, retryable, `retry_after_ms` 3000, and a message (placeholder text) saying the garden's seed list couldn't be read yet. This covers plantings that would end up with the default soil too, because the absence of a saved soil type is only known after the load. The planner's own plantings (yearly repeats, shared gardens, imported plans) follow the same rule and retry on their existing schedules; nothing falls back to the default soil. The seed shop dependency is an accepted v1 limit. The garden page answers from the same state: before the first load it says the soil types aren't known yet rather than reporting the default. With this ruling folded, mint the candidate slice plan.";
    let plan = spec_ruling_plan(&document_with_rulings(ruling)).unwrap();
    assert_eq!(plan.ordinary, ruling);
    assert!(plan.dispositions.is_empty(), "{:?}", plan.dispositions);
}

#[test]
fn numbered_design_is_folded_even_when_some_rulings_name_slices_and_order() {
    let ruling = concat!(
        "Owner rulings (GARDEN, 1 Jan 2030). The folded spec is accepted as the design; no further review round (project rule: one round per campaign). These rulings add to it:\n",
        "1. Old harvest notes never repeat. A copied garden plan carries the first garden's /garden/notes. Before the planner opens a copied plan, every note about one harvest from the first garden must be cleared and must never be shown, counted or shared: harvest lists, open reminders, seed orders, photo folders and weather notes. Check what `Plan::start_new_season` (or its equivalent) already removes. Add a planner test: a plan carrying an old harvest list and an open reminder opens with the copied marker and neither shows nor counts them. If the existing cleanup leaves something, clear it for the copied plan only, and say so in the handoff.\n",
        "2. Notes named after a bed move with the renamed bed. Besides the bed list, any planner note named after the old bed or its row number moves to the new name, or is dropped when it only speeds up a page: photo pins, watering dates, seed-order drafts and sowing markers. The S2 worker lists in its handoff every such note it found and what it did with each. A pin that keeps a photo in the album must not be dropped while the renamed bed needs it.\n",
        "3. A second check in the watering timer. Besides garden, gardener and existence, `copy_schedule` refuses a schedule that its own notes show attached to a running or paused tap, if the timer keeps such a note. If it keeps none, the planner's pause button is the only check: the S1 worker says which applies and does not add a new list of taps for it.\n",
        "4. Fences. If the AddBed request type lives in a folder shared by the planner and the phone page, the S2 slice owns that type's new optional field; S3 only sets it. A slice that needs a file outside its fence asks the head first.\n",
        "5. Acceptance case 1 is the gate for the fixed-name photo folder. S5 runs after S3, and nothing goes to the garden page before the head has run cases 1-4 on the test page.",
    );
    let plan = spec_ruling_plan(&document_with_rulings(ruling)).unwrap();
    assert_eq!(plan.ordinary, ruling);
    assert!(plan.dispositions.is_empty(), "{:?}", plan.dispositions);
}

#[test]
fn pure_slice_ordering_block_does_not_start_a_fold() {
    for text in [
        "Merge slices s3 and s4; s5 depends on s2.",
        "1. Order the slices so s2 lands before s4.\n2. In the slice plan, slice `s3` depends on `s1` and `s2`.",
    ] {
        let plan = spec_ruling_plan(&document_with_rulings(text)).unwrap();
        assert!(plan.ordinary.is_empty(), "{}", plan.ordinary);
        assert_eq!(plan.dispositions["owner-guidance"], SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION);
    }
}

#[test]
fn mixed_numbered_guidance_sets_aside_only_the_complete_slice_ordering_item() {
    let text = "1. Audio stream setup waits until the handshake completes.\n2. S5 runs after S3.\n3. S1 runs before S2. Its requests carry a correlation id.";
    let document = document_with_rulings(text);
    let plan = spec_ruling_plan(&document).unwrap();
    assert_eq!(plan.ordinary_ids, ["owner-guidance"]);
    assert!(
        plan.ordinary.contains("Audio stream setup waits"),
        "{}",
        plan.ordinary
    );
    assert!(
        !plan.ordinary.contains("S5 runs after S3"),
        "{}",
        plan.ordinary
    );
    assert!(
        plan.ordinary
            .contains("S1 runs before S2. Its requests carry a correlation id."),
        "{}",
        plan.ordinary
    );
    assert_eq!(plan.dispositions.len(), 1);
    assert_eq!(
        plan.dispositions["owner-guidance-slice-plan-2"],
        SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION
    );
    assert!(plan.apply(&document).sections[SPEC_REFIRE_RULINGS_SECTION].contains(text));
}
