//! Whether a switch may leave a chat's closed messages in sealed parts, and
//! whether a list of parts still covers everything the chat had before.

use cortexkit_role_llm_runner::sealed as contract;
use prefrontal_core_store::runner_head::switch_harness::SwitchHistory;

use super::ports::{PartEnd, SealedPart, SealedStores};

/// What a move with sealed history depends on.
#[derive(Clone, Copy, Debug)]
pub struct HistoryFacts<'a> {
    /// The parts of the chat's newest committed sealed switch. The list is empty
    /// when nothing of the chat was closed by then.
    pub stored_parts: Option<&'a [SealedPart]>,
    pub source: Option<&'a SealedStores>,
    pub destination: Option<&'a SealedStores>,
    /// Why the destination couldn't read the chat's messages, although it reads
    /// their stores. `None` when it can, and between harnesses of one module,
    /// where nothing is compared.
    pub missing_format: Option<&'a contract::MissingFormat>,
    /// The source's own word for why it can't seal this chat now.
    pub blocked: Option<&'a str>,
    pub compaction_provider: bool,
}

/// Why a chat can't switch with sealed history.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryRefusal {
    SourceCannotSeal,
    DestinationCannotSeal,
    DestinationCannotReadParts,
    /// The source is too old to say which record formats the chat needs, or it
    /// can't tell for this chat.
    SourceOutdated,
    /// The destination lacks a record format that the chat needs, or is too old
    /// to say which ones it reads.
    DestinationOutdated,
    CompactionProviderCannotFollow,
    /// The older messages can't be sealed before the chat is summarized again.
    NeedsSummary,
    /// The source misses older messages, or can't read them.
    Damaged,
    /// The source can't seal this chat, for a cause that this version doesn't know.
    Blocked,
}

impl HistoryRefusal {
    /// `reason` is the word of `seal_blocked` in the runner's `session.head`.
    fn from_blocked(reason: &str) -> Self {
        match reason {
            "calls_unanswered" | "cut_not_sealed" | "enrollment_not_sealed" | "no_message_ids" => {
                Self::NeedsSummary
            }
            "incomplete" | "damaged" => Self::Damaged,
            "unsupported" => Self::SourceOutdated,
            _ => Self::Blocked,
        }
    }

    /// The person reads the sentence that belongs to the code in
    /// `harness_switch_app`.
    pub fn code(self) -> &'static str {
        match self {
            Self::SourceCannotSeal | Self::SourceOutdated => "sealed_history_source_unsupported",
            Self::DestinationCannotSeal | Self::DestinationOutdated => {
                "sealed_history_destination_unsupported"
            }
            Self::DestinationCannotReadParts => "sealed_history_parts_unreadable",
            Self::CompactionProviderCannotFollow => "sealed_history_compaction_unsupported",
            Self::NeedsSummary => "sealed_history_needs_summary",
            Self::Damaged => "sealed_history_damaged",
            Self::Blocked => "sealed_history_blocked",
        }
    }
}

impl From<&contract::MissingFormat> for HistoryRefusal {
    fn from(missing: &contract::MissingFormat) -> Self {
        use contract::MissingFormat::*;
        match missing {
            NeededUnknown | BothUnknown => Self::SourceOutdated,
            Name { .. } | ReadableUnknown => Self::DestinationOutdated,
            // A reason that a later contract adds must refuse as well.
            _ => Self::DestinationOutdated,
        }
    }
}

/// Check whether the chat can move with sealed history before anything is frozen or held.
pub fn choose_history(facts: HistoryFacts<'_>) -> Result<SwitchHistory, HistoryRefusal> {
    sealing_obstacle(&facts).map_or(Ok(SwitchHistory::Sealed), Err)
}

fn sealing_obstacle(facts: &HistoryFacts<'_>) -> Option<HistoryRefusal> {
    let Some(source) = facts.source else {
        return Some(HistoryRefusal::SourceCannotSeal);
    };
    let Some(destination) = facts.destination else {
        return Some(HistoryRefusal::DestinationCannotSeal);
    };
    if let Some(reason) = facts.blocked {
        return Some(HistoryRefusal::from_blocked(reason));
    }
    let readable = |store: &String| destination.reads.contains(store);
    let parts = facts.stored_parts.unwrap_or_default();
    if !readable(&source.store) || !parts.iter().all(|part| readable(&part.store)) {
        return Some(HistoryRefusal::DestinationCannotReadParts);
    }
    if let Some(missing) = facts.missing_format {
        return Some(missing.into());
    }
    (!facts.compaction_provider).then_some(HistoryRefusal::CompactionProviderCannotFollow)
}

/// Check a source's list of parts by itself and against the list the chat was
/// committed with, and name the rule it breaks. A list that lost or changed an
/// older part would lose that part's messages for good. An empty list says that
/// nothing of the chat is closed yet, so it is valid only while none was saved.
pub fn check_list(saved: Option<&[SealedPart]>, new: &[SealedPart]) -> Result<(), &'static str> {
    let new = wire_parts(new);
    contract::check_parts(&new).map_err(parts_reason)?;
    contract::check_successor(&wire_parts(saved.unwrap_or_default()), &new)
        .map_err(successor_reason)
}

/// The parts in the runner contract's own type.
pub fn wire_parts(parts: &[SealedPart]) -> Vec<contract::SealedPart> {
    parts
        .iter()
        .map(|part| {
            contract::SealedPart::new(
                contract::PartRef::new(&part.store, &part.locator, &part.incarnation),
                &part.position,
                part.first,
                part.tag_before,
                contract::SealedThrough::new(
                    part.through.ordinal,
                    &part.through.mid,
                    part.through.tag_checkpoint,
                ),
            )
        })
        .collect()
}

/// The parts of a runner's answer in the form the store keeps.
pub fn stored_parts(parts: Vec<contract::SealedPart>) -> Vec<SealedPart> {
    parts
        .into_iter()
        .map(|part| SealedPart {
            store: part.store,
            locator: part.locator,
            incarnation: part.incarnation,
            position: part.position,
            first: part.first,
            tag_before: part.tag_before,
            through: PartEnd {
                ordinal: part.through.ordinal,
                mid: part.through.mid,
                tag_checkpoint: part.through.tag_checkpoint,
            },
        })
        .collect()
}

fn parts_reason(error: contract::PartsError) -> &'static str {
    use contract::PartsError::*;
    match error {
        Length => "too_many_parts",
        First { .. } | ThroughOrdinal { .. } => "message_numbers_broken",
        TagBefore { .. } | ThroughTagCheckpoint { .. } => "tag_numbers_broken",
        _ => "malformed_part",
    }
}

fn successor_reason(error: contract::SuccessorError) -> &'static str {
    use contract::SuccessorError::*;
    match error {
        Saved(_) => "saved_parts_broken",
        New(error) => parts_reason(error),
        Removed { .. } => "part_lost",
        ChangedEarlierPart { .. } => "older_part_changed",
        ChangedLastIdentity { .. } => "last_part_replaced",
        OrdinalWentBack { .. } | TagCheckpointWentBack { .. } => "last_part_shrank",
        ChangedMidAtSameOrdinal { .. } => "last_message_changed",
        _ => "parts_changed",
    }
}
