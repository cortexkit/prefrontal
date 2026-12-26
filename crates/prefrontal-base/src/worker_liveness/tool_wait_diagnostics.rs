//! Bounded diagnostic context for the watchdog's external-tool observations.

use super::stall_watchdog::tool_waits_on_parent;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Default)]
struct Observation {
    read_gap: Option<String>,
    logged: Option<(String, Option<String>, String)>,
}
prefrontal_core::held_bytes!(Observation { read_gap, logged });

#[derive(Default)]
pub struct ToolWaitDiagnostics(Mutex<HashMap<String, Observation>>);

impl ToolWaitDiagnostics {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.tool_waits", &self.0);
    }
}

impl ToolWaitDiagnostics {
    pub fn read(&self, task: &str, gap: Option<String>) {
        self.0
            .lock()
            .expect("tool wait diagnostics poisoned")
            .entry(task.into())
            .or_default()
            .read_gap = gap;
    }

    /// Whether the last read of the task's chat stopped short of its newest step.
    pub fn newest_step_missed(&self, task: &str) -> bool {
        self.0
            .lock()
            .expect("tool wait diagnostics poisoned")
            .get(task)
            .and_then(|observation| observation.read_gap.as_deref())
            == Some(crate::llm_runner_consumer::LlmRunnerConsumer::NEWEST_STEP_NOT_REACHED)
    }

    pub fn log(&self, task: &str, session: &str, run: Option<&str>, outcome: &str, detail: &str) {
        if let Some(line) = self.line(task, session, run, outcome, detail) {
            eprintln!("{line}");
        }
    }

    fn line(
        &self,
        task: &str,
        session: &str,
        run: Option<&str>,
        outcome: &str,
        detail: &str,
    ) -> Option<String> {
        let mut observations = self.0.lock().expect("tool wait diagnostics poisoned");
        let observation = observations.entry(task.into()).or_default();
        let outcome = format!(
            "{outcome}/{}",
            observation.read_gap.as_deref().unwrap_or("read_ok")
        );
        let key = (session.to_owned(), run.map(str::to_owned), outcome.clone());
        if observation.logged.as_ref() == Some(&key) {
            return None;
        }
        observation.logged = Some(key);
        Some(format!(
            "[owned-tool-wait] task={task} session={session} run={} outcome={outcome} {detail}",
            run.unwrap_or("none")
        ))
    }

    pub fn retain_tasks(&self, running: &HashSet<String>) {
        self.0
            .lock()
            .expect("tool wait diagnostics poisoned")
            .retain(|task, _| running.contains(task));
    }
}

fn message_label(message: &CanonicalMessage) -> String {
    format!(
        "id={:?},seq={:?},created_at={}",
        message.message_id, message.seq, message.created_at
    )
}

fn result_detail(message: &CanonicalMessage, part: &CanonicalPart) -> String {
    let CanonicalPart::ToolResult {
        content,
        is_error,
        call_id,
    } = part
    else {
        unreachable!()
    };
    // Only the size: people send their logs along with a report, and a result can
    // hold anything that a tool read.
    let bytes = content
        .as_str()
        .map_or_else(|| content.to_string().len(), str::len);
    format!("result_message=({}) result_call_id={call_id:?} result_state=unavailable_canonical result_is_error={is_error} result_bytes={bytes}", message_label(message))
}

/// Explain the same newest-message and result checks used by the tool parser without
/// changing its verdict. Canonical results omit Broca's part state.
pub fn transcript_outcome(messages: Option<&[CanonicalMessage]>) -> (&'static str, String) {
    let Some(messages) = messages else {
        return ("read_unknown", String::new());
    };
    if messages.is_empty() {
        return ("read_empty", String::new());
    }
    if let Some(tool) = super::stall_watchdog::visible_in_flight_tool(messages) {
        return (
            if tool_waits_on_parent(&tool.name) {
                "parent_wait_excluded"
            } else {
                "unfinished_transcript_call"
            },
            format!(
                "call_id={:?} tool={:?} call_started_at={:?}",
                tool.key, tool.name, tool.started_at
            ),
        );
    }
    let order = TranscriptOrder::new(messages);
    let Some((message_index, message)) = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| !message.is_compaction && message.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))
    else {
        return ("no_assistant", format!("messages={}", messages.len()));
    };
    let label = format!("newest_assistant=({})", message_label(message));
    let Some((
        part_index,
        CanonicalPart::ToolCall {
            name,
            state,
            call_id,
            ..
        },
    )) = message
        .parts
        .iter()
        .enumerate()
        .rev()
        .find(|(_, part)| matches!(part, CanonicalPart::ToolCall { .. }))
    else {
        return ("newest_assistant_has_no_tool", label);
    };
    let detail = format!("{label} call_id={call_id:?} tool={name:?} call_state={state:?}");
    if state.is_some_and(|state| state.is_finished()) {
        return ("newest_call_finished", detail);
    }
    if let Some((_, result_message, result)) = messages
        .iter()
        .enumerate()
        .filter(|(index, candidate)| {
            !candidate.is_compaction
                && order
                    .cmp((*index, candidate), (message_index, message))
                    .is_gt()
        })
        .find_map(|(index, candidate)| {
            candidate
                .parts
                .iter()
                .find(|part| matches!(part, CanonicalPart::ToolResult { call_id: result_id, .. } if call_id.is_none() || result_id.is_none() || call_id == result_id))
                .map(|part| (index, candidate, part))
        })
    {
        return (
            "newest_call_closed_by_later_result",
            format!("{detail} {}", result_detail(result_message, result)),
        );
    }
    if let Some(result) = message
        .parts
        .iter()
        .skip(part_index + 1)
        .find(|part| matches!(part, CanonicalPart::ToolResult { call_id: result_id, .. } if call_id.is_none() || result_id.is_none() || call_id == result_id))
    {
        return (
            "newest_call_closed_by_same_message_result",
            format!("{detail} {}", result_detail(message, result)),
        );
    }
    if tool_waits_on_parent(name) {
        return ("parent_wait_excluded", detail);
    }
    ("unfinished_transcript_call", detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::{MessageOrder, ToolCallState};

    fn message(parts: Vec<CanonicalPart>, at: i64) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            role: "assistant".into(),
            parts,
            created_at: at,
            completed_at: None,
            seq: Some(MessageOrder::Ordinal(at as u64)),
            message_id: Some(format!("m{at}")),
            is_compaction: false,
            error: None,
        }
    }

    #[test]
    fn logs_only_session_run_or_outcome_changes_and_prunes_finished_tasks() {
        let diagnostics = ToolWaitDiagnostics::default();
        let line = || diagnostics.line("task", "session", Some("run"), "read_empty", "first");
        assert!(line().is_some());
        assert!(line().is_none());
        assert!(diagnostics
            .line(
                "task",
                "session",
                Some("run"),
                "read_empty",
                "changed details"
            )
            .is_none());
        diagnostics.read("task", Some("before_lineage_start_at_0".into()));
        assert!(line().unwrap().contains("before_lineage_start_at_0"));
        assert!(line().is_none());
        diagnostics.read("task", None);
        assert!(line().is_some());
        assert!(diagnostics
            .line("task", "session", Some("next-run"), "in_flight", "")
            .is_some());
        assert!(diagnostics
            .line("task", "next-session", Some("next-run"), "in_flight", "")
            .is_some());
        diagnostics.retain_tasks(&HashSet::new());
        assert!(line().is_some());
    }

    #[test]
    fn reports_parser_rejection_and_keeps_the_closing_result_out_of_the_log() {
        assert_eq!(transcript_outcome(None).0, "read_unknown");
        assert_eq!(transcript_outcome(Some(&[])).0, "read_empty");
        let mut messages = vec![message(vec![], 1)];
        assert_eq!(
            transcript_outcome(Some(&messages)).0,
            "newest_assistant_has_no_tool"
        );
        messages[0].parts.push(CanonicalPart::ToolCall {
            name: "bash".into(),
            in_flight: None,
            input: serde_json::json!({}),
            state: Some(ToolCallState::Running),
            call_id: Some("call-1".into()),
            started_at: Some(1),
        });
        assert_eq!(
            transcript_outcome(Some(&messages)).0,
            "unfinished_transcript_call"
        );
        messages.push(message(
            vec![CanonicalPart::ToolResult {
                call_id: Some("call-1".into()),
                content: serde_json::json!(format!("still\nrunning\t{}", "x".repeat(100))),
                is_error: false,
            }],
            2,
        ));
        messages[1].role = "tool".into();
        let (outcome, detail) = transcript_outcome(Some(&messages));
        assert_eq!(outcome, "newest_call_closed_by_later_result");
        assert!(detail.contains("call-1") && detail.contains("m2"));
        assert!(detail.contains("result_state=unavailable_canonical"));
        assert!(detail.contains("result_bytes=114"), "{detail}");
        assert!(
            !detail.contains("still") && !detail.contains('x'),
            "{detail}"
        );
        if let CanonicalPart::ToolCall { state, .. } = &mut messages[0].parts[0] {
            *state = Some(ToolCallState::Completed);
        }
        assert_eq!(
            transcript_outcome(Some(&messages)).0,
            "newest_call_finished"
        );
    }
}
