//! The explore lane: research across modules, history and the web.
//!
//! An explore task ends with `submit({answer})`. Core runs the citation check
//! inside that tool's handler: every `path:line` or `path:start-end` in the
//! answer must point at lines the task itself read. The first failing submit
//! gets its failures back as the tool result in the same run; the second
//! submit is always accepted, with remaining failures added as the caller
//! note. A run that ends without an accepted submit delivers its final text
//! (checked once) or the rejected submit's answer, each with the caller note,
//! and only fails when it has neither.

use std::path::Path;

use super::citations::{self, CitationFailure};
use super::reads::SourceRead;

/// The core-served tool an explore session ends with. Map sessions declare
/// their own `submit` holding ranges; the tool name is shared, and the
/// session binding tells core which lane serves the call.
pub const SUBMIT_TOOL_NAME: &str = "submit";

pub const CONTRACT: crate::structured_output::OneshotContract =
    crate::structured_output::OneshotContract::submit_tool(
        "sidekick.explore",
        "sidekick_explore",
        submit_schema,
        |reply| serde_json::from_str(reply).is_ok_and(|value| decode_submit(&value).is_ok()),
    );

/// The `submit` tool declaration offered to explore sessions. Core serves it;
/// programs never see it.
pub fn submit_tool_declaration() -> serde_json::Value {
    serde_json::json!({
        "name": SUBMIT_TOOL_NAME,
        "module": prefrontal_core::MODULE_ID,
        "description": "Submit the research answer once it cites only lines this task read. answer holds the complete answer as markdown; every path:line or path:start-end citation in it must point at lines this task's session read.",
        "input_schema": submit_schema()
    })
}

fn submit_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["answer"],
        "properties": {
            "answer": {"type": "string"}
        }
    })
}

/// Decode a `submit` call's arguments into the answer. Unknown members are
/// refused so a second lane key cannot silently change which job runs, and a
/// blank answer is refused because an empty answer cites nothing.
pub fn decode_submit(arguments: &serde_json::Value) -> Result<String, String> {
    let object = arguments
        .as_object()
        .ok_or_else(|| "submit requires answer: the complete markdown answer".to_string())?;
    for key in object.keys() {
        if key != "answer" {
            return Err(format!("submit has unknown field {key}"));
        }
    }
    let answer = object
        .get("answer")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "submit requires answer: the complete markdown answer".to_string())?;
    if answer.trim().is_empty() {
        return Err("submit requires answer: the complete markdown answer".to_string());
    }
    Ok(answer.to_string())
}

/// What one explore submit means: accepted with its answer, or rejected with
/// feedback for the same run. The rejection carries the cited answer so a run
/// that ends without further text can still deliver it.
pub enum FirstSubmit {
    Accepted {
        answer: String,
    },
    Rejected {
        feedback: String,
        failures: Vec<CitationFailure>,
        answer: String,
    },
}

/// Handle one submit. A clean answer is accepted. Otherwise the caller gets
/// the citation failures back with reasons, to fix in the same run.
pub fn handle_first_submit(binding: &Path, reads: &[SourceRead], answer: &str) -> FirstSubmit {
    let failures = citations::check(answer, binding, reads);
    if failures.is_empty() {
        FirstSubmit::Accepted {
            answer: answer.to_string(),
        }
    } else {
        FirstSubmit::Rejected {
            feedback: citations::feedback(&failures),
            failures,
            answer: answer.to_string(),
        }
    }
}

/// Handle the follow-up submit, and any final text that arrives without a
/// submit. It is always accepted; any still-failing citation is added as the
/// caller-note line under the answer.
pub fn handle_second_submit(
    binding: &Path,
    reads: &[SourceRead],
    answer: &str,
) -> (String, Vec<CitationFailure>) {
    let failures = citations::check(answer, binding, reads);
    if failures.is_empty() {
        (answer.to_string(), Vec::new())
    } else {
        (
            format!("{answer}\n\n{}", citations::caller_note(&failures)),
            failures,
        )
    }
}

#[cfg(test)]
mod tests;
