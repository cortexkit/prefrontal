//! Degenerate-output detection for a streaming worker.
//!
//! A model can stop making progress while still streaming: its newest reasoning or text part
//! keeps growing, but the tail is one short line (or a small cycle of short lines) repeated
//! hundreds of times, and no tool call ever follows. Every activity clock reads that session as
//! alive, because it is emitting tokens. This module recognises the shape from a bounded sample of
//! the newest part's tail so the liveness sweep can stop the task instead of letting it burn
//! output until an operator notices.
//!
//! The detector is pure: callers hand it the transcript they already read and it only looks at
//! the last [`DEGENERATION_SAMPLE_CHARS`] characters of the newest part.

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};

/// Terminal reason (and failure-text prefix) for a worker stopped because its output looped.
pub const DEGENERATE_OUTPUT: &str = "degenerate_output";

/// How much of the newest part's tail is sampled on each liveness pass. 4 KiB holds roughly a
/// hundred cycles of the observed loops ("Let me write." / "Let me issue." / "Let me go." is 41
/// characters a cycle with its blank separators), which is far above the repeat threshold, while
/// keeping each pass independent of how long the part has grown.
pub const DEGENERATION_SAMPLE_CHARS: usize = 4_096;

/// Longest cycle, in non-blank lines, the detector looks for. Recorded loops cycle through two to
/// six short phrases ("Let me write." / "Go." / "OK." ...); eight leaves headroom without letting a
/// long, legitimately structured passage (a numbered plan restated once) count as a cycle.
pub const DEGENERATION_MAX_CYCLE_LINES: usize = 8;

/// A line longer than this is prose, not a stuck phrase. Loop lines are short, up to about 50
/// characters; a model restating a full sentence of its plan is not what this detector hunts.
pub const DEGENERATION_MAX_LINE_CHARS: usize = 80;

/// Consecutive repeats of the tail cycle, inside the sample, that mark the part as degenerate.
///
/// Ordinary long reasoning repeats a little: "Let me check the tests." restated a few times, a
/// list whose last rows match, or a function's closing braces, which compare equal once
/// indentation is trimmed. Such runs stay at five repeats or fewer. A stuck model ("Let me
/// search." / "Let me read." until its output budget is gone, with no tool call) goes well past
/// ten. Ten therefore leaves a wide margin above ordinary text and still catches short loops.
pub const DEGENERATION_MIN_REPEATS: usize = 10;

/// Which kind of part degenerated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DegeneratePartKind {
    Reasoning,
    Text,
}

impl DegeneratePartKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Reasoning => "reasoning",
            Self::Text => "text",
        }
    }
}

/// A detected loop at the tail of the newest part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Degeneration {
    pub kind: DegeneratePartKind,
    /// The repeating lines, oldest first, trimmed.
    pub cycle: Vec<String>,
    /// Consecutive repeats of the cycle over the whole part (not only the sample).
    pub repeats: usize,
    /// Total characters in the part so far.
    pub part_chars: usize,
}

impl Degeneration {
    /// Failure text carried on the terminal row and into the parent's failure wake.
    pub fn failure_text(&self) -> String {
        let cycle = self
            .cycle
            .iter()
            .map(|line| format!("{line:?}"))
            .collect::<Vec<_>>()
            .join(" / ");
        let shape = if self.cycle.len() == 1 {
            format!("the line {cycle} repeated {} times", self.repeats)
        } else {
            format!(
                "a {}-line cycle {cycle} repeated {} times",
                self.cycle.len(),
                self.repeats
            )
        };
        format!(
            "{DEGENERATE_OUTPUT}: the worker's streaming {} part ({} chars, no tool call after it) ends in {shape}; the task was stopped and not re-prompted, because the same model on the same brief is likely to loop again",
            self.kind.label(),
            self.part_chars
        )
    }
}

/// The newest assistant part, when it is reasoning or text with nothing after it in the newest
/// assistant message. A tool call, tool result or turn end after the part means the model moved
/// on, so there is nothing streaming to judge.
pub fn newest_streaming_part(messages: &[CanonicalMessage]) -> Option<(DegeneratePartKind, &str)> {
    let message = messages
        .iter()
        .rev()
        .find(|message| !message.is_compaction && message.role == "assistant")?;
    match message.parts.last()? {
        CanonicalPart::Reasoning { text } => Some((DegeneratePartKind::Reasoning, text)),
        CanonicalPart::Text { text } => Some((DegeneratePartKind::Text, text)),
        _ => None,
    }
}

/// Detect a degenerate loop at the tail of the newest streaming part.
pub fn detect_degeneration(messages: &[CanonicalMessage]) -> Option<Degeneration> {
    let (kind, text) = newest_streaming_part(messages)?;
    let sampled = sampled_lines(tail_chars(text), text);
    let (period, sampled_repeats) = tail_cycle(&sampled)?;
    if sampled_repeats < DEGENERATION_MIN_REPEATS {
        return None;
    }
    // A cycle made only of punctuation is code being written out (closing braces of deep
    // nesting, a table rule), not a model repeating itself: every observed loop repeats words.
    // Stopping a worker is irreversible, so this shape never counts, however long the run.
    if sampled[sampled.len() - period..]
        .iter()
        .all(|line| !line.chars().any(char::is_alphanumeric))
    {
        return None;
    }
    // Only a confirmed loop pays for the whole-part count, so the failure text can say how long
    // the model has been stuck rather than how much of it fit in the sample.
    let lines = sampled_lines(text, text);
    let repeats = trailing_run_repeats(&lines, period).max(sampled_repeats);
    let cycle = lines[lines.len() - period..]
        .iter()
        .map(|line| (*line).to_string())
        .collect();
    Some(Degeneration {
        kind,
        cycle,
        repeats,
        part_chars: text.chars().count(),
    })
}

/// The last [`DEGENERATION_SAMPLE_CHARS`] characters of `text`, cut on a character boundary.
fn tail_chars(text: &str) -> &str {
    let start = text
        .char_indices()
        .rev()
        .nth(DEGENERATION_SAMPLE_CHARS - 1)
        .map_or(0, |(index, _)| index);
    &text[start..]
}

/// Non-blank trimmed lines of `window`, a suffix of `whole`. When the window starts mid-part its
/// first line is a fragment, and the final line may still be streaming, so both are dropped.
fn sampled_lines<'a>(window: &'a str, whole: &str) -> Vec<&'a str> {
    let mut lines = window.split('\n').collect::<Vec<_>>();
    if window.len() < whole.len() && !lines.is_empty() {
        lines.remove(0);
    }
    lines.pop();
    lines
        .into_iter()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect()
}

/// The cycle length and repeat count that best explain the end of `lines`, if any cycle of short
/// lines repeats at least twice. Ties go to the shorter cycle.
fn tail_cycle(lines: &[&str]) -> Option<(usize, usize)> {
    let mut best: Option<(usize, usize)> = None;
    for period in 1..=DEGENERATION_MAX_CYCLE_LINES {
        if lines.len() < period * 2 {
            break;
        }
        let cycle = &lines[lines.len() - period..];
        if cycle
            .iter()
            .any(|line| line.chars().count() > DEGENERATION_MAX_LINE_CHARS)
        {
            continue;
        }
        let repeats = trailing_run_repeats(lines, period);
        if repeats >= 2 && best.map_or(true, |(_, best_repeats)| repeats > best_repeats) {
            best = Some((period, repeats));
        }
    }
    best
}

/// How many whole times the last `period` lines repeat back-to-back at the end of `lines`.
fn trailing_run_repeats(lines: &[&str], period: usize) -> usize {
    if period == 0 || lines.len() < period {
        return 0;
    }
    let matching = (period..lines.len())
        .rev()
        .take_while(|&index| lines[index] == lines[index - period])
        .count();
    (matching + period) / period
}

#[cfg(any(test, feature = "test-support"))]
pub mod fixtures {
    use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};

    /// A reasoning part with a repeating tail and an incomplete final line,
    /// so detection works before the reasoning part has finished streaming.
    pub const SPECIMEN_LOOPING_REASONING: &str =
        include_str!("../../../prefrontal-core-module/tests/fixtures/degenerate-output/specimen-looping-reasoning.txt");

    /// A long reasoning part that ends with five closing braces on separate
    /// lines. Ordinary code structure should not count as a reasoning loop.
    pub const LEGITIMATE_LONG_REASONING: &str =
        include_str!("../../../prefrontal-core-module/tests/fixtures/degenerate-output/legitimate-long-reasoning.txt");

    /// One in-flight assistant message whose parts are exactly `parts`.
    pub fn streaming_message(parts: Vec<CanonicalPart>) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts,
            created_at: 1_790_115_077_799,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: Some("msg_Example0000000000000003".into()),
        }
    }

    pub fn streaming_reasoning(text: &str) -> Vec<CanonicalMessage> {
        vec![streaming_message(vec![CanonicalPart::Reasoning {
            text: text.to_string(),
        }])]
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;
    use prefrontal_core::manager::canonical::ToolCallState;

    #[cfg(test)]
    #[test]
    fn the_recorded_looping_reasoning_tail_is_detected_with_its_cycle_and_count() {
        let found = detect_degeneration(&streaming_reasoning(SPECIMEN_LOOPING_REASONING))
            .expect("the recorded loop must be detected");
        assert_eq!(found.kind, DegeneratePartKind::Reasoning);
        assert_eq!(found.part_chars, 40_222);
        assert_eq!(
            found.cycle,
            vec!["Let me go.", "Let me write.", "Let me issue."],
            "the cycle is read from the tail, oldest line first"
        );
        assert!(
            (550..=620).contains(&found.repeats),
            "the whole-part count, not the sample's, is reported: {}",
            found.repeats
        );
        let text = found.failure_text();
        assert!(text.starts_with("degenerate_output: "), "{text}");
        assert!(text.contains("\"Let me go.\""), "{text}");
        assert!(
            text.contains(&format!("repeated {} times", found.repeats)),
            "{text}"
        );
        assert!(text.contains("40222 chars"), "{text}");
    }

    #[cfg(test)]
    #[test]
    fn a_long_legitimate_reasoning_part_is_not_detected() {
        assert_eq!(
            detect_degeneration(&streaming_reasoning(LEGITIMATE_LONG_REASONING)),
            None,
            "five closing braces at the end of real reasoning are ordinary repetition"
        );
        // The near miss is real: the tail does repeat, just not often enough.
        let lines = sampled_lines(
            tail_chars(LEGITIMATE_LONG_REASONING),
            LEGITIMATE_LONG_REASONING,
        );
        assert_eq!(tail_cycle(&lines), Some((1, 5)));
    }

    #[cfg(test)]
    #[test]
    fn a_looping_part_followed_by_a_tool_call_is_not_detected() {
        let messages = vec![streaming_message(vec![
            CanonicalPart::Reasoning {
                text: SPECIMEN_LOOPING_REASONING.to_string(),
            },
            CanonicalPart::ToolCall {
                name: "bash".into(),
                in_flight: None,
                input: serde_json::json!({}),
                state: Some(ToolCallState::Running),
                call_id: None,
                started_at: None,
            },
        ])];
        assert_eq!(detect_degeneration(&messages), None);
    }

    #[cfg(test)]
    #[test]
    fn a_short_repetition_under_the_threshold_is_not_detected_and_the_threshold_is_exact() {
        // Replay the recorded part as it streamed. Before its loop reaches the threshold nothing
        // is detected; the first detection happens exactly when the cycle count reaches it.
        let mut first_detection = None;
        let mut largest_undetected_run = 0;
        for (index, _) in SPECIMEN_LOOPING_REASONING.match_indices('\n') {
            let prefix = &SPECIMEN_LOOPING_REASONING[..=index];
            let lines = sampled_lines(tail_chars(prefix), prefix);
            let sampled = tail_cycle(&lines).map_or(0, |(_, repeats)| repeats);
            match detect_degeneration(&streaming_reasoning(prefix)) {
                Some(found) => {
                    first_detection = Some(found);
                    break;
                }
                None => largest_undetected_run = largest_undetected_run.max(sampled),
            }
        }
        let first = first_detection.expect("the loop is eventually detected");
        assert_eq!(first.repeats, DEGENERATION_MIN_REPEATS);
        assert!(
            (3..DEGENERATION_MIN_REPEATS).contains(&largest_undetected_run),
            "the loop was seen repeating below the threshold and left alone: {largest_undetected_run}"
        );
    }

    #[cfg(test)]
    #[test]
    fn a_long_run_of_punctuation_only_lines_is_code_not_a_loop() {
        // Twelve closing braces clear the repeat threshold on their own; the run is still code.
        let mut code = String::from("Writing the nested match out now:\n");
        code.push_str(&"}\n".repeat(12));
        code.push_str("next");
        assert_eq!(detect_degeneration(&streaming_reasoning(&code)), None);
        // Its twin on the same shape: the same run made of words is a loop.
        let mut words = String::from("Writing the nested match out now:\n");
        words.push_str(&"Let me go.\n".repeat(12));
        words.push_str("next");
        assert!(detect_degeneration(&streaming_reasoning(&words)).is_some());
    }

    #[cfg(test)]
    #[test]
    fn reusing_the_sample_matches_resampling_for_word_and_punctuation_cycles() {
        // Preserve the former two-sample flow as a reference for the sample-reuse refactor.
        fn detect_with_resampling(messages: &[CanonicalMessage]) -> Option<Degeneration> {
            let (kind, text) = newest_streaming_part(messages)?;
            let (period, sampled_repeats) = tail_cycle(&sampled_lines(tail_chars(text), text))?;
            if sampled_repeats < DEGENERATION_MIN_REPEATS {
                return None;
            }
            let sampled = sampled_lines(tail_chars(text), text);
            if sampled[sampled.len() - period..]
                .iter()
                .all(|line| !line.chars().any(char::is_alphanumeric))
            {
                return None;
            }
            let lines = sampled_lines(text, text);
            let repeats = trailing_run_repeats(&lines, period).max(sampled_repeats);
            let cycle = lines[lines.len() - period..]
                .iter()
                .map(|line| (*line).to_string())
                .collect();
            Some(Degeneration {
                kind,
                cycle,
                repeats,
                part_chars: text.chars().count(),
            })
        }

        let punctuation = format!("{}unfinished", "  }}\n\n  --\n".repeat(500));
        for (text, is_loop) in [(SPECIMEN_LOOPING_REASONING, true), (&punctuation, false)] {
            let (_, repeats) = tail_cycle(&sampled_lines(tail_chars(text), text))
                .expect("both inputs have a repeated tail cycle");
            assert!(repeats >= DEGENERATION_MIN_REPEATS);
            let messages = streaming_reasoning(text);
            let before = detect_with_resampling(&messages);
            assert_eq!(before.is_some(), is_loop);
            assert_eq!(detect_degeneration(&messages), before);
        }
    }

    #[cfg(test)]
    #[test]
    fn a_completed_message_ending_in_a_turn_end_is_not_streaming() {
        let messages = vec![streaming_message(vec![
            CanonicalPart::Reasoning {
                text: SPECIMEN_LOOPING_REASONING.to_string(),
            },
            CanonicalPart::TurnEnd {
                stop_reason: prefrontal_core::manager::canonical::StopReason::Length,
            },
        ])];
        assert_eq!(detect_degeneration(&messages), None);
    }
}
