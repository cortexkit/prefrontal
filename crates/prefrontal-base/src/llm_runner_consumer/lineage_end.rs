//! Marks the newest assistant message with how a runner lineage ended.

use super::*;

pub(super) fn append_turn_end(messages: &mut [CanonicalMessage], stop_reason: StopReason) {
    if let Some(last) = newest_assistant_mut(messages) {
        let has_same = last
            .parts
            .iter()
            .any(|p| matches!(p, CanonicalPart::TurnEnd { stop_reason: sr } if *sr == stop_reason));
        if !has_same {
            last.parts.push(CanonicalPart::TurnEnd { stop_reason });
        }
    }
}

/// The ratified producer error-class vocabulary (BROCA error-class contract).
/// The DECODE stays open on purpose: an unratified class passes through
/// faithfully, and this list exists only to make the crossing loud.
const RATIFIED_ERROR_CLASSES: [&str; 4] = [
    "transient",
    "permanent",
    "auth_required",
    "context_overflow",
];

pub(super) fn attach_lineage_error(
    messages: &mut [CanonicalMessage],
    error: Option<&LlmRunnerLineageError>,
) {
    if let Some(error) = error {
        if !RATIFIED_ERROR_CLASSES.contains(&error.class.as_str()) {
            // A class outside the ratified set is most likely a producer-local
            // class that missed its serialize-time projection (BROCA named
            // ProviderUnavailable as the candidate). Passing it through is
            // correct; passing it through SILENTLY would swallow their bug.
            eprintln!(
                "[runner] unknown_error_class '{}': outside the ratified vocabulary - report to BROCA, do not accommodate",
                error.class
            );
        }
    }
    let Some(last) = newest_assistant_mut(messages) else {
        return;
    };
    if last.error.is_some() {
        return;
    }
    let (name, message) = error
        .map(|error| (error.class.clone(), error.message.clone()))
        .unwrap_or_else(|| {
            (
                "LlmRunnerError".to_string(),
                "Broca reported an error".to_string(),
            )
        });
    last.error = Some(CanonicalMessageError { name, message });
}

fn newest_assistant_mut(messages: &mut [CanonicalMessage]) -> Option<&mut CanonicalMessage> {
    let order = prefrontal_core::manager::canonical::TranscriptOrder::new(messages);
    let index = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| message.role == "assistant" && !message.is_compaction)
        .max_by(|left, right| order.cmp(*left, *right))
        .map(|(index, _)| index)?;
    messages.get_mut(index)
}
