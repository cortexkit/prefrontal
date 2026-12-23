//! The completion GATE (pure decision). A `session.idle` (event or poll) is NECESSARY
//! but not SUFFICIENT to mark a task done. The three rules below are applied in order:
//!
//!   1. VALID OUTPUT FIRST: the session must have produced real output (an assistant
//!      content part OR a tool message after start) before ANY completion path. Guards
//!      premature completion when idle fires before the agent responds.
//!   2. TODO RULE: incomplete todos BLOCK completion ONLY when there is no completed
//!      assistant stop. A completed stop WINS over stale todos: an agent can finish
//!      without ticking off its list.
//!   3. TURN-END REQUIRED: completion requires `saw_turn_end`: a CANONICAL `turn.ended`
//!      observed after start (ANY, not "latest"). OpenCode maps its `step-finish:stop`
//!      part → this; Pi maps `turn_end` → this. The module
//!      never inspects a harness-specific stop-part shape.
//!
//! This module is the DECISION over the three signals; the transcript PARSING that
//! computes them from a `host.session_messages` read (what counts as valid output / a
//! stop / a compaction message) is the message-inspection layer, built with the host
//! read op (the signals' contract is documented on [`CompletionSignals`]). Finalization
//! (a worker's commit and clean worktree) is NOT decided here: `finalization_contract` in
//! `prefrontal-base` checks it.

use crate::manager::canonical::{CanonicalMessage, CanonicalMessageError, CanonicalPart};
use crate::manager::worker_output::shows_work;

/// The three signals the gate decides over, computed from the CANONICAL event stream /
/// transcript by the adapter-fed inspection layer. Each
/// is scoped to AFTER the task's `started_at` and excludes compaction. The vocabulary
/// is canonical, NOT a specific harness's shape (status is a set, turn-end is an event).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletionSignals {
    /// The session produced real output after start: a canonical assistant-content part
    /// (text / tool_call) OR a tool result. NOT merely an idle/empty turn. The
    /// premature-completion guard: false means "idle fired before any work".
    pub has_valid_output: bool,
    /// The session has at least one not-yet-complete todo. OPTIONAL across harnesses:
    /// only harnesses with a native todo concept supply it (OpenCode). Pi/ACP/Codex
    /// have none → this is always false there (absent ⇒ not blocking).
    pub has_incomplete_todos: bool,
    /// A canonical `turn.ended` was observed after start (ANY, not "latest"). OpenCode
    /// maps its `step-finish:reason=stop` part → this; Pi maps `turn_end` → this. The
    /// module never inspects a harness-specific stop-part shape.
    pub saw_turn_end: bool,
}

/// What the gate decides. Only `Complete` finishes the task; every `Wait*` keeps it
/// running (and feeds the stall watchdog with the corresponding reason).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionDecision {
    /// All conditions met: the task is genuinely done.
    Complete,
    /// No real output yet (idle fired before the agent produced anything). Keep
    /// running; this is the zombie-start / premature-idle case.
    WaitNoOutput,
    /// Has output, but incomplete todos AND no completed stop: work is mid-flight.
    WaitIncompleteTodos,
    /// Has output, todos are fine (or a stop exists) but no completed assistant stop
    /// has been observed yet: the agent has not signalled it finished its turn.
    WaitMissingStop,
}

impl CompletionDecision {
    /// Why an idle worker isn't finished, as its stall record names it. `None` when it is.
    pub fn stall_reason(self) -> Option<&'static str> {
        match self {
            CompletionDecision::Complete => None,
            CompletionDecision::WaitNoOutput => Some("missing_output"),
            CompletionDecision::WaitIncompleteTodos => Some("incomplete_todos"),
            CompletionDecision::WaitMissingStop => Some("missing_assistant_stop"),
        }
    }
}

/// Decide whether an idle/terminal session has actually COMPLETED. Pure; the caller
/// performs the completion (abort child → notify parent) or keeps the task running.
/// The order is: valid-output guard → todo-vs-stop rule → stop-required.
pub fn decide_completion(signals: &CompletionSignals) -> CompletionDecision {
    // 1. Valid-output guard FIRST: no real output → not a completion (premature idle).
    if !signals.has_valid_output {
        return CompletionDecision::WaitNoOutput;
    }
    // 2. Todo rule: incomplete todos block ONLY when there is no completed stop.
    if signals.has_incomplete_todos && !signals.saw_turn_end {
        return CompletionDecision::WaitIncompleteTodos;
    }
    // 3. A completed assistant stop is REQUIRED to finish.
    if !signals.saw_turn_end {
        return CompletionDecision::WaitMissingStop;
    }
    CompletionDecision::Complete
}

/// Read `(has_valid_output, saw_turn_end)` from a fresh transcript, never from events.
///
/// Only messages from `started_at` on count, without any tolerance: a session can carry
/// messages of an earlier turn, and their output together with an empty new turn would
/// finish a task that did nothing. The task's own first message can't be earlier, because
/// `started_at` is taken before the session gets its prompt, on the same clock. Compaction
/// messages repeat old work and count for neither signal.
pub fn compute_signals(messages: &[CanonicalMessage], started_at: i64) -> (bool, bool) {
    let mut has_valid_output = false;
    let mut saw_turn_end = false;
    let new_messages = messages
        .iter()
        .filter(|message| !message.is_compaction && message.created_at >= started_at);
    for message in new_messages {
        let assistant = message.role == "assistant";
        // A user's or system message can hold the same kinds of parts.
        let from_worker = assistant || message.role == "tool";
        for part in &message.parts {
            has_valid_output |= from_worker && shows_work(part);
            saw_turn_end |= assistant
                && matches!(part, CanonicalPart::TurnEnd { stop_reason } if stop_reason.is_terminal_stop());
        }
    }
    (has_valid_output, saw_turn_end)
}

/// Whether there is a terminal turn-end STRICTLY AFTER `floor` (`created_at > floor`). Used for the
/// parent-answer boundary: the question-turn stop that EMITTED an ask sits at/before the answer
/// time, so only a stop produced AFTER the child resumes with the answer may complete it. STRICT `>`
/// (no grace) so a pre-answer stop is never admitted as post-answer → no false completion on the
/// pre-answer transcript when the parent answers quickly.
pub fn saw_terminal_stop_strictly_after(messages: &[CanonicalMessage], floor: i64) -> bool {
    for message in messages {
        if message.is_compaction || message.role != "assistant" || message.created_at <= floor {
            continue;
        }
        for part in &message.parts {
            if let CanonicalPart::TurnEnd { stop_reason } = part {
                if stop_reason.is_terminal_stop() {
                    return true;
                }
            }
        }
    }
    false
}

/// The LATEST assistant-message error in a transcript (the message-level error the adapter
/// pre-extracts onto `CanonicalMessage.error`), scoped to post-`started_at` and excluding
/// compaction messages. It lets a terminal error that arrived WITHOUT a live event (or after a restart) still be seen, by
/// scanning the transcript on every gate eval. Returns `None` when there is no such error.
pub fn latest_assistant_error(
    messages: &[CanonicalMessage],
    started_at: i64,
) -> Option<&CanonicalMessageError> {
    let order = super::canonical::TranscriptOrder::new(messages);
    messages
        .iter()
        .enumerate()
        // STRICT post-start (no skew grace): a terminal error from a carried-over pre-start
        // transcript row must not terminalize this task as failed (mirrors the saw_turn_end scope).
        .filter(|(_, m)| m.role == "assistant" && !m.is_compaction && m.created_at >= started_at)
        // Pick the NEWEST by the `(created_at, seq)` key: two errors in the SAME ms
        // are ordered by seq, so the genuinely-later error wins rather than a transcript-order tie.
        .filter(|(_, m)| m.error.is_some())
        .max_by(|a, b| order.cmp(*a, *b))
        .and_then(|(_, m)| m.error.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::canonical::{CanonicalMessage, CanonicalPart, StopReason};

    fn assistant(parts: Vec<CanonicalPart>, created_at: i64) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts,
            created_at,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }
    }

    fn signals(output: bool, todos: bool, stop: bool) -> CompletionSignals {
        CompletionSignals {
            has_valid_output: output,
            has_incomplete_todos: todos,
            saw_turn_end: stop,
        }
    }

    #[test]
    fn complete_needs_output_no_blocking_todos_and_a_stop() {
        assert_eq!(
            decide_completion(&signals(true, false, true)),
            CompletionDecision::Complete
        );
    }

    #[test]
    fn no_valid_output_never_completes_even_with_a_stop() {
        // The premature-idle guard: idle fired before real work.
        assert_eq!(
            decide_completion(&signals(false, false, true)),
            CompletionDecision::WaitNoOutput
        );
        assert_eq!(
            decide_completion(&signals(false, true, true)),
            CompletionDecision::WaitNoOutput
        );
    }

    #[test]
    fn incomplete_todos_block_only_without_a_completed_stop() {
        // Incomplete todos + no stop → wait.
        assert_eq!(
            decide_completion(&signals(true, true, false)),
            CompletionDecision::WaitIncompleteTodos
        );
        // Incomplete todos but a completed stop → the stop WINS.
        assert_eq!(
            decide_completion(&signals(true, true, true)),
            CompletionDecision::Complete
        );
    }

    #[test]
    fn output_but_no_stop_waits_for_the_stop() {
        assert_eq!(
            decide_completion(&signals(true, false, false)),
            CompletionDecision::WaitMissingStop
        );
    }

    #[test]
    fn stall_reasons_map_each_wait_state() {
        assert_eq!(CompletionDecision::Complete.stall_reason(), None);
        assert_eq!(
            CompletionDecision::WaitNoOutput.stall_reason(),
            Some("missing_output")
        );
        assert_eq!(
            CompletionDecision::WaitIncompleteTodos.stall_reason(),
            Some("incomplete_todos")
        );
        assert_eq!(
            CompletionDecision::WaitMissingStop.stall_reason(),
            Some("missing_assistant_stop")
        );
    }

    // ── compute_signals (the fresh-read fold) ──────────────────────────────────

    #[test]
    fn fold_text_output_and_terminal_stop() {
        let msgs = vec![assistant(
            vec![
                CanonicalPart::Text {
                    text: "did the work".into(),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            100,
        )];
        assert_eq!(compute_signals(&msgs, 50), (true, true));
    }

    #[test]
    fn fold_compaction_is_excluded_from_both_signals() {
        let mut compaction = assistant(
            vec![
                CanonicalPart::Text {
                    text: "summary".into(),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            200,
        );
        compaction.is_compaction = true;
        // A compaction message contributes neither valid output nor a turn-end.
        assert_eq!(compute_signals(&[compaction], 50), (false, false));
    }

    #[test]
    fn fold_valid_output_and_stop_are_both_post_start_scoped() {
        // BOTH signals are post-start scoped. A PRE-start valid-output text (well before start:
        // beyond the small skew grace) does NOT count (pre-start output + a post-start empty stop
        // would otherwise be a false completion), and a PRE-start stop does not count either.
        let pre_start_text = assistant(
            vec![CanonicalPart::Text {
                text: "early work".into(),
            }],
            1_000_000,
        );
        assert_eq!(
            compute_signals(&[pre_start_text], 1_050_000),
            (false, false),
            "pre-start output is NOT counted"
        );
        let pre_start_stop = assistant(
            vec![CanonicalPart::TurnEnd {
                stop_reason: StopReason::Stop,
            }],
            1_000_000,
        );
        assert_eq!(
            compute_signals(&[pre_start_stop], 1_050_000),
            (false, false),
            "a pre-start stop is filtered out"
        );
        // POST-start output + stop ARE seen.
        let post_start = assistant(
            vec![
                CanonicalPart::Text {
                    text: "real work".into(),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            1_100_000,
        );
        assert_eq!(
            compute_signals(&[post_start], 1_050_000),
            (true, true),
            "post-start output + stop both count"
        );
    }

    #[test]
    fn pre_start_carryover_output_plus_post_start_stop_does_not_false_complete() {
        // A false completion: carried-over PRE-start assistant output (real work from
        // a prior turn) at created_at < started_at, plus a post-start EMPTY stop. Valid-output is now
        // STRICT post-start, so the pre-start output does NOT count → has_valid_output=false → the
        // pair cannot complete even though the stop is post-start.
        let started_at = 1_000_000;
        let carryover = assistant(
            vec![CanonicalPart::Text {
                text: "old work".into(),
            }],
            started_at - 5_000,
        );
        let post_start_stop = assistant(
            vec![CanonicalPart::TurnEnd {
                stop_reason: StopReason::Stop,
            }],
            started_at + 10,
        );
        let (valid, stop) = compute_signals(&[carryover, post_start_stop], started_at);
        assert!(!valid, "pre-start carried-over output is NOT valid output");
        assert!(stop, "the post-start stop is still seen");
        // and the gate decision is therefore NOT complete (valid-output is required).
    }

    #[test]
    fn the_tasks_own_first_turn_completes_no_grace_needed() {
        // The GLM never-complete concern is single-host-impossible: started_at is captured BEFORE the
        // create dispatch and the host stamps the first message AFTER it on the SAME clock, so a real
        // first message+stop is always created_at >= started_at. Verify the boundary: a message+stop
        // stamped exactly AT started_at completes (no grace required).
        let started_at = 1_000_000;
        let first_turn = assistant(
            vec![
                CanonicalPart::Text {
                    text: "work".into(),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            started_at,
        );
        assert_eq!(
            compute_signals(&[first_turn], started_at),
            (true, true),
            "own first turn at started_at completes"
        );
    }

    #[test]
    fn fold_counts_text_on_tool_role_messages() {
        let tool_msg = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![CanonicalPart::Text {
                text: "tool output".into(),
            }],
            created_at: 100,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        };
        assert!(
            compute_signals(&[tool_msg], 50).0,
            "tool-role text is valid output"
        );
    }

    #[test]
    fn fold_empty_whitespace_text_is_not_valid_output() {
        let msgs = vec![assistant(
            vec![CanonicalPart::Text {
                text: "   \n ".into(),
            }],
            100,
        )];
        assert_eq!(compute_signals(&msgs, 50), (false, false));
    }

    #[test]
    fn fold_reasoning_and_tool_call_count_as_output() {
        let reasoning = assistant(
            vec![CanonicalPart::Reasoning {
                text: "thinking".into(),
            }],
            100,
        );
        assert!(
            compute_signals(&[reasoning], 50).0,
            "assistant reasoning counts as output"
        );
        let tool_call = assistant(
            vec![CanonicalPart::ToolCall {
                name: "bash".into(),
                in_flight: None,
                input: serde_json::json!({}),
                state: None,
                call_id: None,
                started_at: None,
            }],
            100,
        );
        assert!(compute_signals(&[tool_call], 50).0);
    }

    #[test]
    fn fold_tool_result_content_emptiness() {
        let empty = vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![CanonicalPart::ToolResult {
                call_id: None,
                content: serde_json::json!(""),
                is_error: false,
            }],
            created_at: 100,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }];
        assert!(
            !compute_signals(&empty, 50).0,
            "empty tool result is not output"
        );
        let full = vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![CanonicalPart::ToolResult {
                call_id: None,
                content: serde_json::json!("rows"),
                is_error: false,
            }],
            created_at: 100,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }];
        assert!(compute_signals(&full, 50).0);
    }

    #[test]
    fn fold_tool_parts_on_non_assistant_tool_roles_do_not_count() {
        // Valid output is role-gated to assistant/tool for EVERY content kind: a user (or
        // system) message carrying tool-like parts must not satisfy valid output.
        for role in ["user", "system"] {
            let msg = CanonicalMessage {
                notice: false,
                message_id: None,
                role: role.into(),
                parts: vec![
                    CanonicalPart::ToolCall {
                        name: "bash".into(),
                        in_flight: None,
                        input: serde_json::json!({}),
                        state: None,
                        call_id: None,
                        started_at: None,
                    },
                    CanonicalPart::ToolResult {
                        call_id: None,
                        content: serde_json::json!("rows"),
                        is_error: false,
                    },
                    CanonicalPart::Text { text: "hi".into() },
                ],
                created_at: 100,
                completed_at: None,
                is_compaction: false,
                error: None,
                seq: None,
            };
            assert!(
                !compute_signals(&[msg], 50).0,
                "{role}-role tool parts are not valid output"
            );
        }
    }

    #[test]
    fn latest_assistant_error_picks_the_newest_post_start_assistant_error() {
        let err = |name: &str, at: i64| CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![],
            created_at: at,
            completed_at: None,
            is_compaction: false,
            error: Some(CanonicalMessageError {
                name: name.into(),
                message: "m".into(),
            }),
            seq: None,
        };
        let msgs = vec![err("Old", 100), err("New", 200)];
        assert_eq!(
            latest_assistant_error(&msgs, 50).map(|e| e.name.as_str()),
            Some("New")
        );
        // Pre-start errors (well before start, beyond the skew grace) are excluded.
        assert!(latest_assistant_error(&[err("Pre", 10)], 1_050_000).is_none());
        // A tool-role error is not an ASSISTANT error.
        let tool_err = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![],
            created_at: 200,
            completed_at: None,
            is_compaction: false,
            error: Some(CanonicalMessageError {
                name: "ToolErr".into(),
                message: "m".into(),
            }),
            seq: None,
        };
        assert!(latest_assistant_error(&[tool_err], 50).is_none());
        // No errors → None.
        assert!(latest_assistant_error(&[assistant(vec![], 100)], 50).is_none());
    }

    #[test]
    fn latest_assistant_error_breaks_a_same_ms_tie_by_seq() {
        // Two errors at the IDENTICAL created_at ms: the one with the LATER seq
        // is the genuinely-newer error and must win: ms alone could not order them.
        let err = |name: &str, at: i64, seq: &str| CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![],
            created_at: at,
            completed_at: None,
            is_compaction: false,
            error: Some(CanonicalMessageError {
                name: name.into(),
                message: "m".into(),
            }),
            seq: Some(seq.into()),
        };
        // Same ms, seq "...02" > "...01" → the "Later" error wins regardless of vec order.
        let msgs = vec![
            err("Later", 100, "msg_0aa02"),
            err("Earlier", 100, "msg_0aa01"),
        ];
        assert_eq!(
            latest_assistant_error(&msgs, 50).map(|e| e.name.as_str()),
            Some("Later")
        );
        // A message WITH a seq outranks one without at the same ms (None < Some).
        let mixed = vec![
            CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![],
                created_at: 100,
                completed_at: None,
                is_compaction: false,
                error: Some(CanonicalMessageError {
                    name: "NoSeq".into(),
                    message: "m".into(),
                }),
                seq: None,
            },
            err("HasSeq", 100, "msg_0aa01"),
        ];
        assert_eq!(
            latest_assistant_error(&mixed, 50).map(|e| e.name.as_str()),
            Some("HasSeq")
        );
    }

    #[test]
    fn fold_zero_numeric_tool_result_is_output() {
        // A tool that answers 0 has answered: there is something to read.
        let zero = vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![CanonicalPart::ToolResult {
                call_id: None,
                content: serde_json::json!(0),
                is_error: false,
            }],
            created_at: 100,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }];
        assert!(compute_signals(&zero, 50).0, "0 is content");
        let nonzero = vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            parts: vec![CanonicalPart::ToolResult {
                call_id: None,
                content: serde_json::json!(42),
                is_error: false,
            }],
            created_at: 100,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }];
        assert!(
            compute_signals(&nonzero, 50).0,
            "non-zero number is content"
        );
    }

    #[test]
    fn latest_assistant_error_orders_same_millisecond_bursts() {
        use crate::manager::canonical::MessageOrder;
        for last in [10, 100] {
            let messages: Vec<_> = ((last - 2)..=last)
                .rev()
                .map(|ordinal| {
                    let mut message = assistant(vec![], 1_000);
                    message.seq = Some(MessageOrder::Ordinal(ordinal));
                    message.error = Some(CanonicalMessageError {
                        name: ordinal.to_string(),
                        message: "failure".into(),
                    });
                    message
                })
                .collect();
            assert_eq!(
                latest_assistant_error(&messages, 500).unwrap().name,
                last.to_string()
            );
        }
    }

    #[test]
    fn fold_non_terminal_stop_is_not_a_turn_end() {
        let msgs = vec![assistant(
            vec![
                CanonicalPart::Text { text: "x".into() },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Aborted,
                },
            ],
            100,
        )];
        assert_eq!(
            compute_signals(&msgs, 50),
            (true, false),
            "aborted stop is not a completed turn"
        );
    }

    #[test]
    fn fold_any_post_start_stop_not_latest() {
        // A later message with no stop must NOT unset an earlier stop (the .some() semantics).
        let with_stop = assistant(
            vec![
                CanonicalPart::Text { text: "a".into() },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            100,
        );
        let later_no_stop = assistant(vec![CanonicalPart::Text { text: "b".into() }], 200);
        assert_eq!(
            compute_signals(&[with_stop, later_no_stop], 50),
            (true, true)
        );
    }
}
