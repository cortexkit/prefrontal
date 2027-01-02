use cortexkit_role_llm_runner::sealed::MissingFormat;
use prefrontal_core_store::runner_head::switch_harness::SwitchHistory;

use super::checks::part;
use crate::harness_move::{
    ports::SealedStores,
    sealed::{choose_history, HistoryFacts, HistoryRefusal},
};

fn stores(store: &str, reads: &[&str]) -> SealedStores {
    SealedStores {
        store: store.into(),
        reads: reads.iter().map(|&store| store.into()).collect(),
        formats: None,
    }
}

#[test]
fn a_chat_without_sealed_parts_refuses_each_obstacle_by_name() {
    let source = stores("thalamus-harness", &["thalamus-harness"]);
    let destination = stores("broca", &["broca", "thalamus-harness"]);
    let everyone = HistoryFacts {
        stored_parts: None,
        source: Some(&source),
        destination: Some(&destination),
        missing_format: None,
        blocked: None,
        compaction_provider: true,
    };
    assert_eq!(choose_history(everyone), Ok(SwitchHistory::Sealed));
    let blind = stores("broca", &["broca"]);
    // An earlier switch that found nothing closed left nothing behind.
    let moved_whole = HistoryFacts {
        stored_parts: Some(&[]),
        ..everyone
    };
    assert_eq!(choose_history(moved_whole), Ok(SwitchHistory::Sealed));
    for ready in [everyone, moved_whole] {
        for (facts, refusal) in [
            (
                HistoryFacts {
                    source: None,
                    ..ready
                },
                HistoryRefusal::SourceCannotSeal,
            ),
            (
                HistoryFacts {
                    destination: None,
                    ..ready
                },
                HistoryRefusal::DestinationCannotSeal,
            ),
            (
                HistoryFacts {
                    destination: Some(&blind),
                    ..ready
                },
                HistoryRefusal::DestinationCannotReadParts,
            ),
            (
                HistoryFacts {
                    compaction_provider: false,
                    ..ready
                },
                HistoryRefusal::CompactionProviderCannotFollow,
            ),
        ] {
            assert_eq!(choose_history(facts), Err(refusal), "{facts:?}");
        }
    }
}

#[test]
fn a_chat_that_depends_on_its_parts_is_sealed_or_refused_by_name_but_never_copied() {
    let source = stores("broca", &["broca", "thalamus-harness"]);
    let destination = stores("thalamus-harness", &["thalamus-harness", "broca"]);
    let parts = [part("thalamus-harness", 1, 5), part("broca", 6, 9)];
    let everyone = HistoryFacts {
        stored_parts: Some(&parts),
        source: Some(&source),
        destination: Some(&destination),
        missing_format: None,
        blocked: None,
        compaction_provider: true,
    };
    assert_eq!(choose_history(everyone), Ok(SwitchHistory::Sealed));
    let blind = stores("thalamus-harness", &["thalamus-harness"]);
    for (facts, refusal, code) in [
        (
            HistoryFacts {
                source: None,
                ..everyone
            },
            HistoryRefusal::SourceCannotSeal,
            "sealed_history_source_unsupported",
        ),
        (
            HistoryFacts {
                destination: None,
                ..everyone
            },
            HistoryRefusal::DestinationCannotSeal,
            "sealed_history_destination_unsupported",
        ),
        (
            HistoryFacts {
                destination: Some(&blind),
                ..everyone
            },
            HistoryRefusal::DestinationCannotReadParts,
            "sealed_history_parts_unreadable",
        ),
        (
            HistoryFacts {
                compaction_provider: false,
                ..everyone
            },
            HistoryRefusal::CompactionProviderCannotFollow,
            "sealed_history_compaction_unsupported",
        ),
    ] {
        assert_eq!(choose_history(facts), Err(refusal), "{facts:?}");
        assert_eq!(refusal.code(), code);
    }
}

/// The destination must read the store of every older part, not only the store
/// the source writes now.
#[test]
fn one_unreadable_older_part_refuses_the_switch() {
    let source = stores("thalamus-harness", &["thalamus-harness", "broca"]);
    let destination = stores("thalamus-harness", &["thalamus-harness"]);
    let parts = [
        part("thalamus-harness", 1, 5),
        part("broca", 6, 9),
        part("thalamus-harness", 10, 12),
    ];
    assert_eq!(
        choose_history(HistoryFacts {
            stored_parts: Some(&parts),
            source: Some(&source),
            destination: Some(&destination),
            missing_format: None,
            blocked: None,
            compaction_provider: true,
        }),
        Err(HistoryRefusal::DestinationCannotReadParts)
    );
}

/// The cause belongs to the chat, so it is named before anything that only one destination
/// lacks.
#[test]
fn a_chat_that_cannot_be_sealed_now_is_refused_by_its_cause() {
    let source = stores("thalamus-harness", &["thalamus-harness"]);
    let blind = stores("broca", &["broca"]);
    for (reason, code) in [
        ("calls_unanswered", "sealed_history_needs_summary"),
        ("cut_not_sealed", "sealed_history_needs_summary"),
        ("enrollment_not_sealed", "sealed_history_needs_summary"),
        ("no_message_ids", "sealed_history_needs_summary"),
        ("incomplete", "sealed_history_damaged"),
        ("damaged", "sealed_history_damaged"),
        ("unsupported", "sealed_history_source_unsupported"),
        ("a_later_word", "sealed_history_blocked"),
    ] {
        let refusal = choose_history(HistoryFacts {
            stored_parts: None,
            source: Some(&source),
            destination: Some(&blind),
            missing_format: None,
            blocked: Some(reason),
            compaction_provider: true,
        })
        .unwrap_err();
        assert_eq!(refusal.code(), code, "{reason}");
    }
}

fn missing_name() -> MissingFormat {
    MissingFormat::Name {
        store: "broca".into(),
        name: "record/v9".into(),
    }
}

#[test]
fn a_missing_format_names_the_side_that_needs_an_update() {
    use HistoryRefusal::*;
    for (missing, refusal, code) in [
        (
            missing_name(),
            DestinationOutdated,
            "sealed_history_destination_unsupported",
        ),
        (
            MissingFormat::ReadableUnknown,
            DestinationOutdated,
            "sealed_history_destination_unsupported",
        ),
        (
            MissingFormat::NeededUnknown,
            SourceOutdated,
            "sealed_history_source_unsupported",
        ),
        (
            MissingFormat::BothUnknown,
            SourceOutdated,
            "sealed_history_source_unsupported",
        ),
    ] {
        assert_eq!(HistoryRefusal::from(&missing), refusal, "{missing}");
        assert_eq!(refusal.code(), code, "{missing}");
    }
}

#[test]
fn a_missing_format_is_refused_even_without_parts() {
    let source = stores("broca", &["broca"]);
    let destination = stores("thalamus-harness", &["thalamus-harness", "broca"]);
    let blind = stores("thalamus-harness", &["thalamus-harness"]);
    let parts = [part("broca", 1, 5)];
    let missing = missing_name();
    let free = HistoryFacts {
        stored_parts: None,
        source: Some(&source),
        destination: Some(&destination),
        missing_format: Some(&missing),
        blocked: None,
        compaction_provider: true,
    };
    let bound = HistoryFacts {
        stored_parts: Some(&parts),
        ..free
    };
    let outdated = Err(HistoryRefusal::DestinationOutdated);
    assert_eq!(choose_history(free), outdated);
    assert_eq!(choose_history(bound), outdated);

    // The stores come before the formats, and the formats before the provider.
    let unread_store = |facts| HistoryFacts {
        destination: Some(&blind),
        ..facts
    };
    let no_provider = |facts| HistoryFacts {
        compaction_provider: false,
        ..facts
    };
    assert_eq!(
        choose_history(unread_store(bound)),
        Err(HistoryRefusal::DestinationCannotReadParts)
    );
    assert_eq!(
        choose_history(unread_store(free)),
        Err(HistoryRefusal::DestinationCannotReadParts)
    );
    assert_eq!(choose_history(no_provider(bound)), outdated);
    assert_eq!(choose_history(no_provider(free)), outdated);
    assert_eq!(
        choose_history(HistoryFacts {
            missing_format: None,
            ..no_provider(free)
        }),
        Err(HistoryRefusal::CompactionProviderCannotFollow)
    );
}
