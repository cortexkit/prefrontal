//! Projecting a stored task row into the record shape the runtime's own predicates
//! read.
//!
//! The self-diagnosis read (`diagnostics.findings`) has to apply the very predicates
//! the runtime applies — the idle rule, the submission windows — to rows it fetched
//! with a narrow SQL projection. This module is the one place the two shapes meet, so
//! a check cannot drift into a second copy of a rule.
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::diagnostics::DiagnosticsTaskRow;

use crate::llm_runner_consumer::LlmRunnerRunState;
use crate::work_run_state::decode_run_state;

/// Rebuild the task record a self-diagnosis check projects.
///
/// Only the fields the run-state reader and the submission windows consult are
/// carried: the projection never writes, and copying the large launch payloads would
/// make a reply's reader hold memory it never inspects.
pub fn diagnostics_task_record(row: &DiagnosticsTaskRow) -> ManagerTaskRecord {
    ManagerTaskRecord {
        background_task_id: row.task_id.clone(),
        session_id: row.session_id.clone(),
        agent: row.agent.clone(),
        task_state: Some(row.task_state.clone()),
        status_snapshot: row.task_state.clone(),
        terminal_reason: row.terminal_reason.clone(),
        substrate_run_json: row.progress_json.clone(),
        started_at: Some(row.started_at_ms),
        time_created: row.started_at_ms,
        time_updated: row.started_at_ms,
        row_version: 0,
        ..ManagerTaskRecord::default()
    }
}

/// The runner state core persists on a task. A row with no readable state answers
/// the default: a task that never recorded a run has no active run to report.
pub fn parse_llm_runner_run_state(task: &ManagerTaskRecord) -> LlmRunnerRunState {
    decode_run_state(task.substrate_run_json.as_deref()).unwrap_or_default()
}
