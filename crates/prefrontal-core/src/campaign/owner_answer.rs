//! Match owner answers against the choices offered on campaign asks.

use super::SpecRefireParkAsk;
use crate::ask::AskRequest;

pub const OWNER_LOOP_PARK_LABEL: &str = "park for chair rulings";
const KEEP_PARKED_LABEL: &str = "keep parked";
const CONTINUE_WITH_SEATS_LABEL: &str = "continue with the seats available";

pub fn owner_answer_words(text: &str) -> regex::Matches<'_, '_> {
    static WORD: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"[\p{L}\p{M}\p{N}_]+").unwrap());
    WORD.find_iter(text)
}

/// A label must match the first words, ignoring case and separators. Return the
/// original suffix so punctuation inside rulings (including fences) is preserved.
pub fn strip_owner_loop_label_prefix<'a>(text: &'a str, label: &str) -> Option<&'a str> {
    let mut words = owner_answer_words(text);
    let mut end = None;
    for expected in owner_answer_words(label) {
        let word = words.next()?;
        if !word.as_str().eq_ignore_ascii_case(expected.as_str()) {
            return None;
        }
        end = Some(word.end());
    }
    Some(&text[end?..])
}

pub fn owner_option_suffix<'a>(answer: &'a str, label: &str) -> Option<&'a str> {
    strip_owner_loop_label_prefix(answer, label).or_else(|| {
        // The park-for-rulings option includes instructions that the owner need not copy.
        label
            .strip_prefix(OWNER_LOOP_PARK_LABEL)
            .filter(|tail| tail.starts_with(" (parks until YOU fire:"))?;
        strip_owner_loop_label_prefix(answer, OWNER_LOOP_PARK_LABEL)
    })
}

pub fn match_owner_option<'a, 'b, T>(
    answer: &'a str,
    options: &'b [T],
    label: impl Fn(&T) -> &str,
    numbered: bool,
) -> Option<(&'b T, &'a str)> {
    if numbered {
        if let Some(first) = owner_answer_words(answer).next() {
            let suffix = &answer[first.end()..];
            let after_space = suffix.trim_start_matches(|c: char| c.is_whitespace() && c != '\n');
            // A bare number or a delimited menu marker is a choice. A quantity
            // such as "1 more round" must not select the menu's first action.
            if first.as_str().bytes().all(|byte| byte.is_ascii_digit())
                && (after_space.is_empty()
                    || after_space.starts_with(['.', ')', ':', '-', ',', '\n']))
            {
                let index = first.as_str().parse::<usize>().ok()?.checked_sub(1)?;
                let option = options.get(index)?;
                let suffix = after_space.get(1..).unwrap_or_default();
                // A numbered answer can repeat the label before supplying its rulings.
                return Some((
                    option,
                    owner_option_suffix(suffix, label(option)).unwrap_or(suffix),
                ));
            }
        }
    }
    // The most specific offered label wins if two labels have the same prefix.
    options
        .iter()
        .filter_map(|option| owner_option_suffix(answer, label(option)).map(|rest| (option, rest)))
        .min_by_key(|(_, rest)| rest.len())
}

pub fn spec_recovery_kind(ask: &AskRequest) -> Option<SpecRefireParkAsk> {
    SpecRefireParkAsk::ALL
        .into_iter()
        .find(|kind| kind.matches_request(&ask.request_id, &ask.asker_session_id))
}

pub fn picked_recovery_option<'a, 'b>(
    ask: &'b AskRequest,
    kind: Option<SpecRefireParkAsk>,
    answer: &'a str,
) -> Option<(&'b str, &'a str)> {
    let numbered = matches!(
        kind,
        Some(SpecRefireParkAsk::SlicePlanAbsent | SpecRefireParkAsk::SlicePlanRejected)
    );
    match_owner_option(
        answer,
        ask.options.as_deref().unwrap_or_default(),
        |option| &option.label,
        numbered,
    )
    .map(|(option, suffix)| (option.label.as_str(), suffix))
}

/// The choice recorded on a recovery ask, for the drive that consumes it.
pub fn spec_recovery_recorded_option(ask: &AskRequest) -> Option<&str> {
    picked_recovery_option(ask, spec_recovery_kind(ask), ask.answer.as_deref()?)
        .map(|(label, _)| label)
}

/// Only an offered continuation choice can release a seat wall.
pub fn answer_continues_without_seat(ask: &AskRequest) -> bool {
    ask.answer
        .as_deref()
        .is_some_and(|answer| continues_without_seat(ask, spec_recovery_kind(ask), answer))
}

fn continues_without_seat(ask: &AskRequest, kind: Option<SpecRefireParkAsk>, answer: &str) -> bool {
    picked_recovery_option(ask, kind, answer)
        .is_some_and(|(label, _)| label == CONTINUE_WITH_SEATS_LABEL)
}

/// Whether the owner's reply leaves the current recovery wall parked.
pub fn recovery_answer_keeps_parked(
    kind: SpecRefireParkAsk,
    ask: &AskRequest,
    answer: &str,
) -> bool {
    match kind {
        // Seating stays parked unless the owner explicitly runs the smaller panel.
        SpecRefireParkAsk::SeatingShortfall => !continues_without_seat(ask, Some(kind), answer),
        // This wall offers the label in the question, not as an AskOption.
        SpecRefireParkAsk::FindingDetail => {
            strip_owner_loop_label_prefix(answer, KEEP_PARKED_LABEL).is_some()
        }
        _ => picked_recovery_option(ask, Some(kind), answer)
            .is_some_and(|(label, _)| label == KEEP_PARKED_LABEL),
    }
}
