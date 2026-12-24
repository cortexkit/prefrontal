//! Notices a worker that is stuck: its model keeps deciding to make the same tool call.
//!
//! The runner's reports are first reduced to calls (one call is reported several times),
//! and calls to decisions (identical calls in one message are chosen at once). Only
//! decisions in a row for the same call are counted.

use serde_json::Value;
use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};

/// This many decisions in a row for the same call mean that the worker is stuck.
pub const STUCK_AFTER: u32 = 20;

/// This tool blocks until a command prints something, ends, or the wait runs out.
const WAITING_TOOL: &str = "bash_watch";

/// A waiting tool that took at least this long did wait, so repeating it is no sign of a loop.
const REAL_WAIT_MS: i64 = 10_000;

/// How much of the arguments the sentence for the worker's parent shows.
const SHOWN_ARGUMENT_CHARS: usize = 200;

/// How many calls, and how many decisions, are remembered to recognise late reports.
/// More than the calls that run side by side in practice.
const REMEMBERED: usize = 1_000;

/// One tool call as the worker's runner reports it.
#[derive(Debug, Clone, Copy)]
pub struct ReportedCall<'a> {
    pub tool: &'a str,
    pub arguments: &'a Value,
    /// The model message that holds the call, when the runner names it.
    pub message_id: Option<&'a str>,
    /// The runner's id of this call, when it has one.
    pub part_id: Option<&'a str>,
    pub at_ms: i64,
}

/// The newest call of one worker run and how many decisions in a row chose it.
///
/// Arguments can be megabytes and a run can make thousands of calls. Calls are therefore
/// kept as 64-bit digests, and only the last [`REMEMBERED`] of them. Forgetting older ones
/// does little harm: a very late report is then taken for a new call, which restarts the
/// count or raises it by one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepeatedCalls {
    row: Option<Row>,
    /// Digests of the part ids already seen.
    parts: VecDeque<u64>,
    /// Digests of a message id with a call that this message holds. They are separate from
    /// `parts` so that one message with very many identical calls can't push out its own
    /// decision and be counted again.
    decisions: VecDeque<u64>,
    /// The sentence from the moment the worker got stuck.
    stuck: Option<String>,
}
crate::held_bytes!(RepeatedCalls {
    parts,
    decisions,
    stuck
});

/// Decisions in a row for the same call.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    tool: String,
    /// Digest of the tool and its arguments.
    call: u64,
    decisions: u32,
    first_at_ms: i64,
    /// When the newest call of the row was first reported.
    newest_at_ms: i64,
}

impl RepeatedCalls {
    pub fn report(&mut self, call: ReportedCall<'_>) {
        if is_unwritten(call.arguments) {
            return;
        }
        let known_part = call
            .part_id
            .is_some_and(|part| !remember(&mut self.parts, digest(part)));
        if known_part {
            return;
        }

        // `Value` hashes objects with their keys in sorted order, so key order doesn't matter.
        let digest_of_call = digest((call.tool, call.arguments));
        let new_decision = call
            .message_id
            .is_none_or(|message| remember(&mut self.decisions, digest((message, digest_of_call))));
        // Without a part id, a repeated report and a second identical call in the message
        // look the same. Neither is a new decision, and a late report must not end the row
        // of a call that came after it.
        if call.part_id.is_none() && !new_decision {
            return;
        }

        let decisions = match &mut self.row {
            Some(row) if row.call == digest_of_call => {
                // Saturating, so a clock that jumped back gives a short or negative wait.
                let waited = call.tool == WAITING_TOOL
                    && call.at_ms.saturating_sub(row.newest_at_ms) >= REAL_WAIT_MS;
                row.newest_at_ms = call.at_ms;
                if new_decision && !waited {
                    row.decisions = row.decisions.saturating_add(1);
                }
                row.decisions
            }
            row => {
                *row = Some(Row {
                    tool: call.tool.to_owned(),
                    call: digest_of_call,
                    decisions: 1,
                    first_at_ms: call.at_ms,
                    newest_at_ms: call.at_ms,
                });
                1
            }
        };

        // The first sentence stays, because the caller looks only now and then.
        if decisions >= STUCK_AFTER && self.stuck.is_none() {
            let first_at_ms = self.row.as_ref().map_or(call.at_ms, |row| row.first_at_ms);
            self.stuck = Some(format!(
                "{} called {decisions} times in {} with identical arguments {}",
                call.tool,
                in_words(call.at_ms.saturating_sub(first_at_ms)),
                shortened(call.arguments.to_string()),
            ));
        }
    }

    /// The tool of the newest call with arguments, and when it was first reported.
    pub fn latest(&self) -> Option<(&str, i64)> {
        self.row
            .as_ref()
            .map(|row| (row.tool.as_str(), row.newest_at_ms))
    }

    /// What the worker keeps repeating, once it is stuck.
    pub fn stuck(&self) -> Option<&str> {
        self.stuck.as_deref()
    }
}

/// Runners report a call with empty arguments while the model is still writing them.
fn is_unwritten(arguments: &Value) -> bool {
    match arguments {
        Value::Null => true,
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    }
}

fn digest(value: impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Adds a digest and drops the oldest one when the list is full. False if it was there already.
fn remember(list: &mut VecDeque<u64>, digest: u64) -> bool {
    if list.contains(&digest) {
        return false;
    }
    if list.len() == REMEMBERED {
        list.pop_front();
    }
    list.push_back(digest);
    true
}

fn in_words(duration_ms: i64) -> String {
    let unit = |amount: i64, name: &str| {
        let plural = if amount == 1 { "" } else { "s" };
        format!("{amount} {name}{plural}")
    };
    // A clock that jumped back can make the duration negative.
    let seconds = duration_ms.max(0) / 1_000;
    let minutes = seconds / 60;
    match (minutes / 60, minutes % 60) {
        (0, 0) if seconds == 0 => "under a second".to_owned(),
        (0, 0) => unit(seconds, "second"),
        (0, minutes) => unit(minutes, "minute"),
        (hours, 0) => unit(hours, "hour"),
        (hours, minutes) => format!("{} {}", unit(hours, "hour"), unit(minutes, "minute")),
    }
}

fn shortened(mut text: String) -> String {
    if let Some((end, _)) = text.char_indices().nth(SHOWN_ARGUMENT_CHARS) {
        text.truncate(end);
        text.push_str("...");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A call without ids, which makes it a decision of its own.
    fn call<'a>(tool: &'a str, arguments: &'a Value, at_ms: i64) -> ReportedCall<'a> {
        ReportedCall {
            tool,
            arguments,
            message_id: None,
            part_id: None,
            at_ms,
        }
    }

    fn decisions(calls: &RepeatedCalls) -> u32 {
        calls.row.as_ref().map_or(0, |row| row.decisions)
    }

    /// Reports one call per entry, one second apart.
    fn after(calls: &[(&str, Value)]) -> RepeatedCalls {
        let mut seen = RepeatedCalls::default();
        for (second, (tool, arguments)) in (0..).zip(calls) {
            seen.report(call(tool, arguments, second * 1_000));
        }
        seen
    }

    #[test]
    fn the_same_call_in_a_row_is_counted_whatever_the_key_order() {
        let forward: Value =
            serde_json::from_str(r#"{"path":"a.rs","range":{"from":1,"to":9}}"#).unwrap();
        let backward: Value =
            serde_json::from_str(r#"{"range":{"to":9,"from":1},"path":"a.rs"}"#).unwrap();
        let seen = after(&[("read", forward), ("read", backward)]);
        assert_eq!(decisions(&seen), 2);
    }

    #[test]
    fn another_tool_or_other_arguments_start_the_count_again() {
        let a = json!({"path": "a.rs"});
        let b = json!({"path": "b.rs"});
        let repeated = [("read", a.clone()), ("read", a.clone())];

        let other_arguments = after(&[&repeated[..], &[("read", b)]].concat());
        assert_eq!(decisions(&other_arguments), 1);

        let other_tool = after(&[&repeated[..], &[("outline", a.clone())]].concat());
        assert_eq!(decisions(&other_tool), 1);

        let back_again = after(&[("read", a.clone()), ("outline", a.clone()), ("read", a)]);
        assert_eq!(decisions(&back_again), 1);
    }

    #[test]
    fn a_report_with_empty_arguments_changes_nothing() {
        let mut seen = after(&[("read", json!({"path": "a.rs"}))]);
        let before = seen.clone();
        for empty in [json!({}), Value::Null] {
            seen.report(ReportedCall {
                message_id: Some("m1"),
                part_id: Some("p1"),
                ..call("grep", &empty, 5_000)
            });
        }
        assert_eq!(seen, before);

        // The same part counts once its arguments are written, from that moment.
        seen.report(ReportedCall {
            message_id: Some("m1"),
            part_id: Some("p1"),
            ..call("grep", &json!({"pattern": "x"}), 6_000)
        });
        assert_eq!(seen.latest(), Some(("grep", 6_000)));
    }

    #[test]
    fn later_reports_of_a_call_change_nothing() {
        let arguments = json!({"command": "make"});
        let report = |at_ms| ReportedCall {
            part_id: Some("p1"),
            ..call("bash", &arguments, at_ms)
        };
        let mut seen = RepeatedCalls::default();
        seen.report(report(1_000));
        let before = seen.clone();
        seen.report(report(2_000));
        seen.report(report(90_000));
        assert_eq!(seen, before);
        assert_eq!(seen.latest(), Some(("bash", 1_000)));
    }

    #[test]
    fn a_call_that_ends_after_a_newer_one_started_is_not_a_new_call() {
        let (make, test) = (json!({"command": "make"}), json!({"command": "test"}));
        // The runner may name the part, or only the message.
        for (first, second) in [(Some("p1"), Some("p2")), (None, None)] {
            let mut seen = RepeatedCalls::default();
            let in_message = |message_id, part_id, arguments, at_ms| ReportedCall {
                message_id: Some(message_id),
                part_id,
                ..call("bash", arguments, at_ms)
            };
            seen.report(in_message("m1", first, &make, 1_000));
            seen.report(in_message("m1", second, &test, 2_000));
            seen.report(in_message("m1", first, &make, 3_000));
            assert_eq!(seen.latest(), Some(("bash", 2_000)));

            // The next message repeats the second call, so its row goes on.
            seen.report(in_message("m2", second.map(|_| "p3"), &test, 4_000));
            assert_eq!(decisions(&seen), 2);
        }
    }

    #[test]
    fn identical_calls_in_one_message_are_one_decision_even_when_interleaved() {
        let arguments = json!({"path": "a.rs"});
        let mut seen = RepeatedCalls::default();
        let mut now = 0;
        for turn in 1..STUCK_AFTER {
            let message = format!("m{turn}");
            for part in ["a", "b", "c", "a", "b", "c"] {
                now += 100;
                seen.report(ReportedCall {
                    message_id: Some(&message),
                    part_id: Some(&format!("{message}-{part}")),
                    ..call("read", &arguments, now)
                });
            }
            assert_eq!(decisions(&seen), turn);
        }
        // A further call of an earlier message isn't a new decision either.
        seen.report(ReportedCall {
            message_id: Some("m3"),
            part_id: Some("m3-late"),
            ..call("read", &arguments, now)
        });
        assert_eq!(seen.stuck(), None);
    }

    #[test]
    fn a_repeated_watch_counts_only_when_it_came_back_early() {
        let build = json!({"taskId": "bash-1"});
        let mut seen = RepeatedCalls::default();
        for (at_ms, expected) in [
            (0, 1),
            (10_000, 1),
            (19_999, 2),
            // Measured from the call before, not from the last one that counted.
            (29_999, 2),
            (39_998, 3),
        ] {
            seen.report(call("bash_watch", &build, at_ms));
            assert_eq!(decisions(&seen), expected, "at {at_ms}");
            assert_eq!(seen.latest(), Some(("bash_watch", at_ms)));
        }
    }

    #[test]
    fn a_repeated_status_always_counts() {
        let build = json!({"taskId": "bash-1"});
        let mut seen = RepeatedCalls::default();
        seen.report(call("bash_status", &build, 0));
        seen.report(call("bash_status", &build, 600_000));
        assert_eq!(decisions(&seen), 2);
    }

    #[test]
    fn the_sentence_names_the_call_the_count_and_the_time() {
        let arguments = json!({"taskId": "bash-1"});
        let mut seen = RepeatedCalls::default();
        for turn in 0..20 {
            assert_eq!(seen.stuck(), None, "after {turn} decisions");
            seen.report(call("bash_status", &arguments, 5_000 + turn * 3_000));
        }
        assert_eq!(
            seen.stuck(),
            Some(
                r#"bash_status called 20 times in 57 seconds with identical arguments {"taskId":"bash-1"}"#
            )
        );
    }

    #[test]
    fn durations_are_written_in_words() {
        const SECOND: i64 = 1_000;
        const MINUTE: i64 = 60 * SECOND;
        const HOUR: i64 = 60 * MINUTE;
        for (duration, words) in [
            (0, "under a second"),
            (999, "under a second"),
            (SECOND, "1 second"),
            (57 * SECOND, "57 seconds"),
            (MINUTE - 1, "59 seconds"),
            (MINUTE, "1 minute"),
            (26 * MINUTE + 40 * SECOND, "26 minutes"),
            (HOUR - 1, "59 minutes"),
            (HOUR + 59 * SECOND, "1 hour"),
            (HOUR + MINUTE, "1 hour 1 minute"),
            (HOUR + 2 * MINUTE, "1 hour 2 minutes"),
            (26 * HOUR, "26 hours"),
        ] {
            assert_eq!(in_words(duration), words);
        }
    }

    #[test]
    fn long_arguments_are_cut_between_characters() {
        // As JSON the text has two more characters, its quotes.
        let shown = |letters: usize| {
            let text = json!("é".repeat(letters));
            let seen = after(&vec![("say", text); 20]);
            let sentence = seen.stuck().unwrap();
            sentence.split_once("arguments ").unwrap().1.to_owned()
        };
        assert_eq!(shown(198), format!("\"{}\"", "é".repeat(198)));
        assert_eq!(shown(199), format!("\"{}...", "é".repeat(199)));
        assert_eq!(shown(5_000), format!("\"{}...", "é".repeat(199)));
    }

    #[test]
    fn a_stuck_worker_stays_stuck_with_the_first_sentence() {
        let (first, second) = (json!({"path": "a.rs"}), json!({"path": "b.rs"}));
        let mut seen = after(&vec![("read", first.clone()); 20]);
        let sentence = seen.stuck().unwrap().to_owned();
        seen.report(call("read", &first, 60_000));
        for turn in 0..25 {
            seen.report(call("read", &second, 100_000 + turn));
            assert_eq!(seen.stuck(), Some(sentence.as_str()));
        }
        assert_eq!(seen.latest(), Some(("read", 100_024)));
    }

    #[test]
    fn reports_without_ids_are_decisions_of_their_own() {
        let arguments = json!({"path": "a.rs"});
        let mut seen = RepeatedCalls::default();
        for expected in 1..=3 {
            // Even at the same moment.
            seen.report(call("read", &arguments, 1_000));
            assert_eq!(decisions(&seen), expected);
        }
    }

    #[test]
    fn a_clock_that_jumps_back_is_no_wait_and_no_panic() {
        let build = json!({"taskId": "bash-1"});
        let mut seen = RepeatedCalls::default();
        for (at_ms, expected) in [(100_000, 1), (50_000, 2), (51_000, 3), (i64::MIN, 4)] {
            seen.report(call("bash_watch", &build, at_ms));
            assert_eq!(decisions(&seen), expected, "at {at_ms}");
        }
        for _ in 4..STUCK_AFTER {
            seen.report(call("bash_watch", &build, i64::MIN));
        }
        assert!(seen.stuck().unwrap().contains(" in under a second "));

        // The longest jump forward there can be.
        let mut seen = RepeatedCalls::default();
        for at_ms in [i64::MIN, i64::MAX] {
            seen.report(call("bash_watch", &build, at_ms));
        }
        assert_eq!(decisions(&seen), 1);
    }

    #[test]
    fn memory_stays_bounded_and_one_huge_message_is_still_one_decision() {
        let arguments = json!({"text": "x".repeat(100_000)});
        let mut seen = RepeatedCalls::default();
        for _start_and_end in 0..2 {
            for part in 0..5_000 {
                seen.report(ReportedCall {
                    message_id: Some("m1"),
                    part_id: Some(&format!("p{part}")),
                    ..call("write", &json!({"path": "a.rs"}), part)
                });
            }
        }
        assert_eq!(decisions(&seen), 1);

        for message in 0..5_000 {
            seen.report(ReportedCall {
                message_id: Some(&format!("other-{message}")),
                ..call("write", &arguments, message)
            });
        }
        assert_eq!(seen.parts.len(), REMEMBERED);
        assert_eq!(seen.decisions.len(), REMEMBERED);
        assert!(seen.stuck().unwrap().len() < 400);
    }
}
