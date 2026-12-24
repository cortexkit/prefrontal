//! Whether a switch may leave a chat's closed messages in sealed parts, and
//! whether a list of parts still covers everything the chat had before.

use cortexkit_role_llm_runner::sealed as contract;
use prefrontal_core_store::runner_head::switch_harness::SwitchHistory;

use super::ports::{PartEnd, SealedPart, SealedStores};

/// What the choice between the two kinds of switch depends on.
#[derive(Clone, Copy, Debug)]
pub struct HistoryFacts<'a> {
    /// The parts of the chat's newest committed sealed switch. The list is empty
    /// when nothing of the chat was closed by then.
    pub stored_parts: Option<&'a [SealedPart]>,
    /// The chat's runner refused earlier to move it without its parts.
    pub runner_requires_parts: bool,
    pub source: Option<&'a SealedStores>,
    pub destination: Option<&'a SealedStores>,
    /// Why the destination couldn't read the chat's messages, although it reads
    /// their stores. `None` when it can, and between harnesses of one module,
    /// where nothing is compared.
    pub missing_format: Option<&'a contract::MissingFormat>,
    pub compaction_provider: bool,
    /// Whether a runner can copy a whole chat between the two harnesses.
    pub can_copy: bool,
}

/// Why a chat can't switch now, because its messages can't stay behind and it
/// can't be copied either.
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
}

impl HistoryRefusal {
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

/// Choose the kind of switch before anything is frozen or held. A chat that
/// depends on its parts is never copied: the copy would lack its older messages.
/// An outdated program is also named when no runner can copy this pair, because
/// an update lets the chat move. The other obstacles then answer `Copy`, and the
/// checks of a copy refuse the pair.
pub fn choose_history(facts: HistoryFacts<'_>) -> Result<SwitchHistory, HistoryRefusal> {
    match sealing_obstacle(&facts) {
        None => Ok(SwitchHistory::Sealed),
        Some(refusal) if depends_on_parts(&facts) => Err(refusal),
        Some(refusal @ (HistoryRefusal::SourceOutdated | HistoryRefusal::DestinationOutdated))
            if !facts.can_copy =>
        {
            Err(refusal)
        }
        Some(_) => Ok(SwitchHistory::Copy),
    }
}

/// A switch with an empty list moved the whole chat, so nothing stayed behind.
fn depends_on_parts(facts: &HistoryFacts<'_>) -> bool {
    facts.runner_requires_parts || facts.stored_parts.is_some_and(|parts| !parts.is_empty())
}

fn sealing_obstacle(facts: &HistoryFacts<'_>) -> Option<HistoryRefusal> {
    let Some(source) = facts.source else {
        return Some(HistoryRefusal::SourceCannotSeal);
    };
    let Some(destination) = facts.destination else {
        return Some(HistoryRefusal::DestinationCannotSeal);
    };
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
