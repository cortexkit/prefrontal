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
fn a_chat_that_depends_on_nothing_is_sealed_when_everyone_can_and_copied_otherwise() {
    let source = stores("thalamus-harness", &["thalamus-harness"]);
    let destination = stores("broca", &["broca", "thalamus-harness"]);
    let everyone = HistoryFacts {
        stored_parts: None,
        runner_requires_parts: false,
        source: Some(&source),
        destination: Some(&destination),
        missing_format: None,
        compaction_provider: true,
        can_copy: true,
    };
    assert_eq!(choose_history(everyone), Ok(SwitchHistory::Sealed));
    let blind = stores("broca", &["broca"]);
    // An earlier switch that found nothing closed left nothing behind.
    let moved_whole = HistoryFacts {
        stored_parts: Some(&[]),
        ..everyone
    };
    assert_eq!(choose_history(moved_whole), Ok(SwitchHistory::Sealed));
    for facts in [
        HistoryFacts {
            source: None,
            ..moved_whole
        },
        HistoryFacts {
            source: None,
            ..everyone
        },
        HistoryFacts {
            destination: None,
            ..everyone
        },
        HistoryFacts {
            destination: Some(&blind),
            ..everyone
        },
        HistoryFacts {
            compaction_provider: false,
            ..everyone
        },
    ] {
        assert_eq!(choose_history(facts), Ok(SwitchHistory::Copy), "{facts:?}");
    }
}

#[test]
fn a_chat_that_depends_on_its_parts_is_sealed_or_refused_by_name_but_never_copied() {
    let source = stores("broca", &["broca", "thalamus-harness"]);
    let destination = stores("thalamus-harness", &["thalamus-harness", "broca"]);
    let parts = [part("thalamus-harness", 1, 5), part("broca", 6, 9)];
    let empty: [_; 0] = [];
    for (stored_parts, runner_requires_parts) in [
        (Some(&parts[..]), false),
        (Some(&parts[..]), true),
        (None, true),
        (Some(&empty[..]), true),
    ] {
        let everyone = HistoryFacts {
            stored_parts,
            runner_requires_parts,
            source: Some(&source),
            destination: Some(&destination),
            missing_format: None,
            compaction_provider: true,
            can_copy: false,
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
            runner_requires_parts: false,
            source: Some(&source),
            destination: Some(&destination),
            missing_format: None,
            compaction_provider: true,
            can_copy: false,
        }),
        Err(HistoryRefusal::DestinationCannotReadParts)
    );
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

/// An outdated program is named also for a chat without parts when no copy is
/// possible. Every other obstacle then answers as before.
#[test]
fn a_missing_format_is_refused_unless_a_copy_can_take_its_place() {
    let source = stores("broca", &["broca"]);
    let destination = stores("thalamus-harness", &["thalamus-harness", "broca"]);
    let blind = stores("thalamus-harness", &["thalamus-harness"]);
    let parts = [part("broca", 1, 5)];
    let missing = missing_name();
    let free = HistoryFacts {
        stored_parts: None,
        runner_requires_parts: false,
        source: Some(&source),
        destination: Some(&destination),
        missing_format: Some(&missing),
        compaction_provider: true,
        can_copy: true,
    };
    let bound = HistoryFacts {
        stored_parts: Some(&parts),
        ..free
    };
    let no_copy = HistoryFacts {
        can_copy: false,
        ..free
    };
    let outdated = Err(HistoryRefusal::DestinationOutdated);
    assert_eq!(choose_history(free), Ok(SwitchHistory::Copy));
    assert_eq!(choose_history(bound), outdated);
    assert_eq!(choose_history(no_copy), outdated);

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
        choose_history(unread_store(no_copy)),
        Ok(SwitchHistory::Copy)
    );
    assert_eq!(choose_history(no_provider(bound)), outdated);
    assert_eq!(choose_history(no_provider(no_copy)), outdated);
    assert_eq!(
        choose_history(HistoryFacts {
            missing_format: None,
            ..no_provider(no_copy)
        }),
        Ok(SwitchHistory::Copy)
    );
}
