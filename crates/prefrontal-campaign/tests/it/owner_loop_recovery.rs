use prefrontal_campaign::spec::{
    panel_carry::answer_continues_without_seat,
    runtime::{
        owner_loop_veto_notice, render_slice_plan_rejected_park_ask, spec_recovery_answer,
        SpecRecoveryAnswer, SpecRefireMode, SPEC_RULING_ACCEPT_CANDIDATE_OPTION,
    },
};
use prefrontal_core::{
    ask::{AskRequest, AskSilencePolicy, SilencePolicyMode},
    campaign::{SlicePlanRejected, SlicePlanRejectionClass, SpecRefireParkAsk},
};
use serde_json::json;

const CAMPAIGN: &str = "ct_recovery";

fn ask(id: String, labels: &[&str]) -> AskRequest {
    serde_json::from_value(json!({
        "requestID": id,
        "purpose": "general",
        "recipientKind": "parent_session",
        "askerSessionID": CAMPAIGN,
        "question": "How should the parked campaign proceed?",
        "options": labels.iter().map(|label| json!({ "label": label })).collect::<Vec<_>>(),
        "answerKind": "single",
        "urgency": "high",
        "blocking": true,
        "askedAt": 0,
    }))
    .unwrap()
}

#[test]
fn keep_parked_is_a_decision_on_every_recovery_ask() {
    for kind in SpecRefireParkAsk::ALL {
        let id = match kind {
            SpecRefireParkAsk::SlicePlanRejected => {
                format!("slice-plan-rejected-fence_citation_refused-{CAMPAIGN}")
            }
            _ => kind.request_id(CAMPAIGN),
        };
        let labels: &[&str] = match kind {
            SpecRefireParkAsk::FindingDetail => &[],
            SpecRefireParkAsk::SeatingShortfall => {
                &["continue with the seats available", "keep parked"]
            }
            SpecRefireParkAsk::RulingApplication => {
                &["supply corrected rulings and refire", "keep parked"]
            }
            SpecRefireParkAsk::SlicePlanRejected => {
                &["supply citation ruling and refire", "keep parked"]
            }
            SpecRefireParkAsk::IntegrationRef => {
                &["repair integration branch and refire", "keep parked"]
            }
            _ => &["refire", "keep parked"],
        };
        let ask = ask(id, labels);
        for answer in [
            "keep parked",
            "  KEEP   PARKED.  ",
            "Keep parked for now",
            "Keep parked; R1. Use src/only.rs.",
        ] {
            assert_eq!(
                spec_recovery_answer(&ask, answer),
                Some(SpecRecoveryAnswer::Record),
                "{kind:?}: {answer:?}"
            );
        }
        for answer in ["keep parkedness", "R1. Use src/only.rs."] {
            let result = spec_recovery_answer(&ask, answer);
            match kind {
                SpecRefireParkAsk::SeatingShortfall => {
                    assert_eq!(result, Some(SpecRecoveryAnswer::Record))
                }
                SpecRefireParkAsk::MergeExhausted
                | SpecRefireParkAsk::SlicePlanAbsent
                | SpecRefireParkAsk::AggregatorCredit => {
                    assert!(
                        matches!(result, Some(SpecRecoveryAnswer::Reask(message)) if message.contains("refire") && message.contains("keep parked")),
                        "{kind:?}: {answer:?}"
                    );
                }
                _ => assert_eq!(
                    result,
                    Some(SpecRecoveryAnswer::Refire {
                        rulings: answer,
                        roster: None,
                        mode: if kind == SpecRefireParkAsk::FindingDetail {
                            SpecRefireMode::Full
                        } else {
                            SpecRefireMode::MintOnly
                        },
                    }),
                    "{kind:?}: {answer:?}"
                ),
            }
        }
    }
}

#[test]
fn seat_walls_recognize_their_offered_wait_labels() {
    for (id, label) in [
        (
            "owner-loop-wall-a1-decode",
            "wait for a compatible reply decoder",
        ),
        ("owner-loop-wall-a2", "wait until 2027-01-03T08:30:00Z"),
    ] {
        let ask = ask(id.into(), &[label, "refire with roster X"]);
        for answer in [
            label.to_owned(),
            format!("  {}!  ", label.to_ascii_uppercase()),
        ] {
            assert_eq!(
                spec_recovery_answer(&ask, &answer),
                Some(SpecRecoveryAnswer::Record),
                "{answer:?}"
            );
        }
        assert_eq!(
            spec_recovery_answer(
                &ask,
                "refire with roster X: test/a, test/b and test/c. R1. Use src/only.rs."
            ),
            Some(SpecRecoveryAnswer::Refire {
                rulings: "R1. Use src/only.rs.",
                mode: SpecRefireMode::Full,
                roster: Some(vec!["test/a", "test/b", "test/c"]),
            })
        );
        for answer in [
            "refire with roster X.",
            "Maybe wait for a compatible reply decoder.",
            "1",
        ] {
            assert!(
                matches!(
                    spec_recovery_answer(&ask, answer),
                    Some(SpecRecoveryAnswer::Reask(_))
                ),
                "{answer}"
            );
        }
    }
}

#[test]
fn provider_wall_menus_only_accept_the_actions_offered_for_that_leg() {
    let switch = "switch the synthesizer pin";
    let release = "continue with the seats available";
    for (id, offered, unavailable) in [("merge", switch, release), ("fanout", release, switch)] {
        let wall = ask(
            format!("owner-loop-wall-{id}"),
            &[offered, "refire with roster X"],
        );
        assert_eq!(
            spec_recovery_answer(&wall, offered),
            Some(SpecRecoveryAnswer::Record)
        );
        assert!(matches!(
            spec_recovery_answer(&wall, unavailable),
            Some(SpecRecoveryAnswer::Reask(_))
        ));
    }
}

#[test]
fn wall_refire_separates_model_names_from_guidance_without_dropping_unknown_names() {
    let wall = ask("owner-loop-wall-a1".into(), &["refire with roster X"]);
    for (answer, names, guidance) in [
        (
            "Refire with roster p/claude-3.5, gemini, and mystery; Keep the examples.",
            vec!["p/claude-3.5", "gemini", "mystery"],
            "Keep the examples.",
        ),
        (
            "refire with roster gemini\n```replace-section\n{}\n```\n",
            vec!["gemini"],
            "```replace-section\n{}\n```\n",
        ),
    ] {
        assert_eq!(
            spec_recovery_answer(&wall, answer),
            Some(SpecRecoveryAnswer::Refire {
                rulings: guidance,
                mode: SpecRefireMode::Full,
                roster: Some(names),
            })
        );
    }
}

#[test]
fn seat_continuation_needs_the_offered_label_at_the_start() {
    let label = "continue with the seats available";
    let mut wall = ask("owner-loop-wall-a3".into(), &[label]);
    for answer in [
        label,
        "  Continue with the seats available!  ",
        "Continue with the seats available only if another reviewer joins.",
    ] {
        wall.answer = Some(answer.to_string());
        assert!(answer_continues_without_seat(&wall), "{answer:?}");
        assert_eq!(
            spec_recovery_answer(&wall, answer),
            Some(SpecRecoveryAnswer::Record),
            "{answer:?}"
        );
    }
    let mut seating = ask(
        SpecRefireParkAsk::SeatingShortfall.request_id(CAMPAIGN),
        &[label, "keep parked"],
    );
    let no_label = "Only if another reviewer joins, continue with the seats available.";
    seating.answer = Some(no_label.to_string());
    assert!(!answer_continues_without_seat(&seating));
    assert_eq!(
        spec_recovery_answer(&seating, no_label),
        Some(SpecRecoveryAnswer::Record)
    );
    seating.options = None;
    seating.answer = Some(label.to_string());
    assert!(!answer_continues_without_seat(&seating));
}

#[test]
fn candidate_acceptance_with_punctuation_is_not_forwarded_as_rulings() {
    let ask = ask(
        SpecRefireParkAsk::RulingApplication.request_id(CAMPAIGN),
        &[SPEC_RULING_ACCEPT_CANDIDATE_OPTION, "keep parked"],
    );
    for answer in [
        "  Accept the candidate as written.  ",
        "Accept the candidate as written only if it keeps the examples.",
    ] {
        assert_eq!(
            spec_recovery_answer(&ask, answer),
            Some(SpecRecoveryAnswer::Record)
        );
    }
}

#[test]
fn only_numbered_recovery_menus_accept_numbers_and_the_tail_is_rulings() {
    let absent = ask(
        SpecRefireParkAsk::SlicePlanAbsent.request_id(CAMPAIGN),
        &["refire", "keep parked"],
    );
    assert_eq!(
        spec_recovery_answer(&absent, "1"),
        Some(SpecRecoveryAnswer::Refire {
            rulings: "",
            roster: None,
            mode: SpecRefireMode::MintOnly
        })
    );
    assert_eq!(
        spec_recovery_answer(&absent, "2. Refire once I have the plan."),
        Some(SpecRecoveryAnswer::Record)
    );
    assert!(matches!(
        spec_recovery_answer(&absent, "1 more round"),
        Some(SpecRecoveryAnswer::Reask(_))
    ));

    let rejected = ask(
        format!("slice-plan-rejected-fence_citation_refused-{CAMPAIGN}"),
        &["supply citation ruling and refire", "keep parked"],
    );
    assert_eq!(
        spec_recovery_answer(
            &rejected,
            "1) Supply citation ruling and refire: R1. Use src/only.rs."
        ),
        Some(SpecRecoveryAnswer::Refire {
            rulings: "R1. Use src/only.rs.",
            roster: None,
            mode: SpecRefireMode::MintOnly
        })
    );
    assert_eq!(
        spec_recovery_answer(&rejected, "1 file is in scope: src/only.rs."),
        Some(SpecRecoveryAnswer::Refire {
            rulings: "1 file is in scope: src/only.rs.",
            roster: None,
            mode: SpecRefireMode::MintOnly,
        })
    );
    let rejected_without_rulings = ask(
        format!("slice-plan-rejected-empty_slice_plan-{CAMPAIGN}"),
        &["refire to regenerate the slice plan", "keep parked"],
    );
    assert!(matches!(
        spec_recovery_answer(&rejected_without_rulings, "R1. Use src/only.rs."),
        Some(SpecRecoveryAnswer::Reask(_))
    ));
}

#[test]
fn veto_notice_uses_the_answer_timestamp_and_only_names_boundary_asks() {
    for id in [
        format!("owner-loop-{CAMPAIGN}-r5"),
        format!("owner-loop-{CAMPAIGN}-mint-r5"),
    ] {
        let mut ask = ask(id, &["park for chair rulings"]);
        ask.silence_policy = Some(AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(100),
            effective_autonomy: 0.0,
        });
        assert!(owner_loop_veto_notice(&ask, Some(99)).is_none());
        assert!(owner_loop_veto_notice(&ask, None).is_none());
        let late = owner_loop_veto_notice(&ask, Some(100)).unwrap();
        assert!(
            late.contains("recorded as late") && late.contains("stays parked"),
            "{late}"
        );

        ask.auto_proceeded_at = Some(101);
        let refused = owner_loop_veto_notice(&ask, None).unwrap();
        assert!(
            refused.contains("not saved") && refused.contains("refire"),
            "{refused}"
        );

        ask.request_id = format!("owner-loop-wall-{CAMPAIGN}-r5");
        assert!(owner_loop_veto_notice(&ask, Some(101)).is_none());
        assert!(owner_loop_veto_notice(&ask, None).is_none());
    }
}

#[test]
fn the_recovery_label_does_not_consume_ruling_markup() {
    let failed = ask(
        SpecRefireParkAsk::RulingApplication.request_id(CAMPAIGN),
        &["supply corrected rulings and refire", "keep parked"],
    );
    for rulings in [
        "---\nrounds: 1\n---\n```replace-section\n{\"section\":\"constraints\"}\n```\n",
        "`constraints` must describe the full public contract.",
    ] {
        let answer = format!("`Supply corrected rulings and refire`:\n\n{rulings}");
        assert_eq!(
            spec_recovery_answer(&failed, &answer),
            Some(SpecRecoveryAnswer::Refire {
                rulings,
                roster: None,
                mode: SpecRefireMode::MintOnly,
            })
        );
    }
}

#[test]
fn a_size_cap_still_missed_after_the_reask_asks_how_to_split() {
    let rejection = SlicePlanRejected {
        classes: vec![SlicePlanRejectionClass::MechanicalValidationRejected],
        detail: "slice s6-integration has 22 acceptance-criteria lines, cap is 12".into(),
    };
    let first = render_slice_plan_rejected_park_ask(CAMPAIGN, &rejection, None);
    assert!(
        first.contains("1. refire to regenerate the slice plan"),
        "{first}"
    );
    let after_reask = render_slice_plan_rejected_park_ask(
        CAMPAIGN,
        &rejection,
        Some("slice s6-integration has 19 acceptance-criteria lines, cap is 12"),
    );
    assert!(
        after_reask.contains("1. supply split ruling and refire"),
        "{after_reask}"
    );
    assert!(
        after_reask.contains("Split s6-integration into"),
        "{after_reask}"
    );

    let split = ask(
        format!("slice-plan-rejected-mechanical_validation_rejected-{CAMPAIGN}"),
        &["supply split ruling and refire", "keep parked"],
    );
    assert_eq!(
        spec_recovery_answer(
            &split,
            "1. Supply split ruling and refire\nSplit s6-integration into s6a and s6b."
        ),
        Some(SpecRecoveryAnswer::Refire {
            rulings: "Split s6-integration into s6a and s6b.",
            roster: None,
            mode: SpecRefireMode::MintOnly,
        })
    );
}
