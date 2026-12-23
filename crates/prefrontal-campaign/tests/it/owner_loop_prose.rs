use prefrontal_campaign::spec::runtime::{
    owner_loop_answer_guidance, owner_loop_ask_options, resolve_owner_loop_ask_answer,
    OwnerLoopAnswer, OwnerLoopAskKind,
};

fn resolved(answer: &str) -> Result<OwnerLoopAnswer, String> {
    resolve_owner_loop_ask_answer(OwnerLoopAskKind::Convergence, "ct_owner_loop", 3, answer)
}

#[test]
fn a_sequence_of_steps_without_an_option_is_reasked() {
    for answer in [
        "One more round to verify the fold, then mint.",
        "Once the ruling lands, mint. For now, run one more round.",
        "Run one more round before minting.",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
}

#[test]
fn conditional_mint_without_an_option_is_reasked() {
    for answer in [
        "Mint after one more round.",
        "Fold and mint after one more round to check the rulings.",
        "Mint, but only after one more round.",
        "Don't park; mint after one more round.",
        "Mint once one more round confirms the fold.",
        "Mint, but not until one more round has run.",
        "Fold the rulings in, then run one more round.",
        "Fold the rulings in, and then run one more round.",
        "Fold these rulings in first; then one more round to check them.",
        "Fold these rulings in then one more round to check them.",
        "Mint when one more round confirms the fold.",
        "Mint then run one more round.",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
}

#[test]
fn a_leading_round_quantity_is_not_a_menu_pick() {
    for answer in [
        "2 more rounds",
        "2 more rounds, then mint.",
        "3 more rounds please",
        "1 more round",
        "2 rounds",
        "2x",
        "2_mint",
        "2é",
        "Mint after 2 more rounds",
        "5 more rounds",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
    let fold_budget = |answer| {
        resolve_owner_loop_ask_answer(OwnerLoopAskKind::FoldBudget, "ct_owner_loop", 1, answer)
    };
    assert!(fold_budget("1 more round").is_err());
    assert_eq!(fold_budget("2."), Ok(OwnerLoopAnswer::SplitCampaign));
    assert_eq!(
        fold_budget("2: one more round"),
        Ok(OwnerLoopAnswer::SplitCampaign)
    );
}

#[test]
fn explicit_owner_options_keep_their_meaning() {
    for answer in [
        "2.",
        "2)",
        "2: one more round",
        "2- one more round",
        "2, one more round",
        "2\none more round",
        "2. More rounds won't help.",
        "2) fold and mint as-is",
        "fold and mint as-is, or park",
        "(FoLd, and\n MINT AS—IS): park for chair rulings.",
    ] {
        assert_eq!(
            resolved(answer),
            Ok(OwnerLoopAnswer::FoldAndMint),
            "{answer:?}"
        );
    }
    assert_eq!(
        resolved("1. Continue 3 more rounds. If the next round does not fold clean, park it."),
        Ok(OwnerLoopAnswer::Continue(3)),
    );
}

#[test]
fn undecidable_owner_prose_asks_the_owner_to_pick() {
    for answer in [
        "Mint after the chair signs off.",
        "Mint after one more round or park.",
        "Mint. After the launch, park for chair rulings.",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
}

#[test]
fn convergence_does_not_infer_a_choice_from_rulings() {
    for answer in [
        "Rulings: keep the cache. Those 2 rounds settled it.",
        "Rulings below; the last 3 rounds already covered the API.",
        "Rulings: keep the cache after 2 rounds of testing.",
        "After 2 rounds.",
        "Rulings: keep the cache; run 2 more rounds.",
        "Those 2 rounds settled the API, but run 1 more round.",
        "Continue 2",
        "Two more rounds please.",
        "Another round to check the fold.",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
}

#[test]
fn a_decision_word_alone_is_not_an_option_but_a_leading_menu_number_is() {
    for answer in [
        "Mint. 3 rounds were enough.",
        "Park it; 2 rounds did not converge.",
        "Mint; 2 rounds settled it.",
    ] {
        assert!(resolved(answer).is_err(), "{answer:?}");
    }
    for answer in [
        "2) Mint. 3 rounds were enough.",
        "2. Mint after the chair signs off.",
        "2. Mint after one more round or park.",
    ] {
        assert_eq!(
            resolved(answer),
            Ok(OwnerLoopAnswer::FoldAndMint),
            "{answer:?}"
        );
    }
    assert!(resolved("2 more rounds, or mint.").is_err());
    assert!(resolved("3 rounds were enough.").is_err());
}

#[test]
fn the_remainder_of_an_option_is_guidance_even_when_it_names_another_option() {
    let answer = "1. Park for chair rulings";
    assert_eq!(resolved(answer), Ok(OwnerLoopAnswer::Continue(3)));
    let options = owner_loop_ask_options(OwnerLoopAskKind::Convergence, "ct_owner_loop", 3);
    assert_eq!(
        owner_loop_answer_guidance(answer, &options).as_deref(),
        Some("Park for chair rulings")
    );
}

#[test]
fn an_old_recorded_park_can_still_import_its_ruling_without_reusing_its_choice() {
    let answer = "3 (park for chair rulings). R1. Preserve the constraints.";
    assert!(resolved(answer).is_err());
    let options = owner_loop_ask_options(OwnerLoopAskKind::Convergence, "ct_owner_loop", 3);
    assert_eq!(
        owner_loop_answer_guidance(answer, &options).as_deref(),
        Some("R1. Preserve the constraints.")
    );
}

#[test]
fn fold_budget_consolidation_prose_does_not_authorize_mint() {
    let budget = |answer| {
        resolve_owner_loop_ask_answer(OwnerLoopAskKind::FoldBudget, "ct_owner_loop", 1, answer)
    };
    for answer in [
        "Fold section 4 into section 3.",
        "Fold the duplicated appendix into section 3, then refire with consolidating rulings.",
        "Don't mint over the ceiling; fold the appendix into section 3 and refire.",
        "Please re-fold the spec with tighter sections.",
        "Fold it again, tighter.",
    ] {
        let refusal = budget(answer).unwrap_err();
        assert!(
            refusal.contains("mint over ceiling")
                && refusal.contains("refire with consolidating rulings"),
            "{refusal}"
        );
    }
    assert_eq!(
        budget("Refire with consolidating rulings: fold section 4 into section 3."),
        Ok(OwnerLoopAnswer::RefireWithConsolidatingRulings)
    );
    assert!(resolved("Mint over ceiling.").is_err());
}
