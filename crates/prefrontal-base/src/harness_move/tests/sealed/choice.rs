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
            compaction_provider: true,
        }),
        Err(HistoryRefusal::DestinationCannotReadParts)
    );
}
