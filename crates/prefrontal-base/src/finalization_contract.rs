//! Agent finalization contracts: the completion-gate checks that keep a worker from being
//! marked `completed` before its work is actually collectible:
//!
//! - A MASON reporting `status: "completed"` with a worktree must have every declared
//!   `changed_files` path committed at the reported `commit_sha` matching worktree HEAD.
//!   Unrelated dirty paths are recorded as `stray_dirty_paths` on the delivery instead of
//!   refusing harvest (a doc refresh must not park a finished report).
//!
//! A failed check soft-gates the task under a `contract:` reason; the sweep ladder sends the
//! contract-specific nudge (up to [`CONTRACT_MAX_NUDGE_ATTEMPTS`]) and parks a blocking
//! ask to the parent when the budget is exhausted and the contract still fails. A missing
//! declaration is not permission to cancel a worker or abandon its uncommitted work.

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use serde_json::Value;

use crate::worktree::TaskWorktree;

/// Nudge budget before an unmet contract is escalated to a blocking parent ask.
pub const CONTRACT_MAX_NUDGE_ATTEMPTS: u32 = 3;
/// Minimum spacing between contract nudges (the sweep runs ~30s; nudging every sweep would burn
/// the 3-nudge budget in 90 seconds while the worker is mid-turn on the previous nudge).
pub const CONTRACT_NUDGE_INTERVAL_MS: i64 = 60_000;
/// Historical terminal reason retained for reading older task records.
pub const OUTPUT_CONTRACT_MISSING: &str = "output_contract_missing";
/// A completed declaration arrived with no commit_sha while the worktree still has real uncommitted source changes.
pub const DECLARED_UNCOMMITTED: &str = "declared_uncommitted";
/// Delivery marker for a completed declaration that produced no commit (gitignored-only or clean report-only).
pub const COMMITLESS_REPORT: &str = "commitless_report";
/// Soft-gate reason prefix that routes a session into the contract ladder instead of the
/// generic stall ladder.
pub const CONTRACT_REASON_PREFIX: &str = "contract:";

const MASON_RESULT_OPEN: &str = "<alfonso_background_result>";
const MASON_RESULT_CLOSE: &str = "</alfonso_background_result>";
/// Repair marker for a result block whose closing tag was omitted but whose remaining text was
/// exactly one valid declaration. The stored block carries it as `result_repair` so repaired
/// deliveries stay countable.
pub const RESULT_REPAIR_MISSING_CLOSE_TAG: &str = "missing_close_tag";

/// Agent classes with a finalization contract. Names match the task row's `agent` column;
/// `alfonso-junior` is the mason agent's pre-rename name still carried by old ledger rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractAgent {
    Mason,
}

pub fn contract_agent(agent: Option<&str>) -> Option<ContractAgent> {
    let normalized = agent
        .unwrap_or("")
        .trim()
        .trim_start_matches('\u{200B}')
        .to_lowercase();
    if normalized == "mason" || normalized == "alfonso-junior" {
        return Some(ContractAgent::Mason);
    }
    None
}

// ── mason ────────────────────────────────────────────────────────────────────

/// A mutation proof reported by Mason when a task requires one.
///
/// This record is deliberately informational at finalization time: incomplete proof data must
/// remain visible to chair review instead of rejecting an old or in-flight worker result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationEvidenceOutcome {
    Reddened,
    Undefended,
    NotReached,
    Hung,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationEvidence {
    pub control: String,
    pub expected_red: String,
    pub captured_output: String,
    pub applied_evidence: Option<String>,
    pub outcome: Option<MutationEvidenceOutcome>,
    pub proof_id: Option<String>,
    pub obligation_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeastConfident {
    pub path: String,
    pub hunk_or_symbol: String,
    pub why: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MasonResult {
    /// "completed" | "blocked" | "failed".
    pub status: String,
    pub changed_files: Vec<String>,
    pub commit_sha: Option<String>,
    /// Absent for legacy workers and for deliveries that did not require mutation proofs.
    pub mutation_evidence: Option<Vec<MutationEvidence>>,
    /// Optional self-report fields remain claims until a chair reconciles them against git.
    pub confidence: Option<u8>,
    pub least_confident: Option<Vec<LeastConfident>>,
    /// `None` for a well-formed block; the repair marker when the manager had to repair the
    /// block's framing to read it.
    pub repair: Option<&'static str>,
}

pub const MASON_RESULT_CONTRACT: crate::structured_output::OneshotContract =
    crate::structured_output::OneshotContract::submit_tool(
        "mason.result",
        "mason_result",
        mason_result_schema,
        |reply| {
            serde_json::from_str(reply).is_ok_and(|value| decode_worker_declaration(&value).is_ok())
        },
    );

fn mason_result_schema() -> Value {
    // Empty lists and strings represent omitted claims without adding nullable unions for every
    // evidence field to the provider's tool schema. The descriptions are the role prompt's own
    // field definitions, so the tool and the prompt ask for the same declaration. The worktree
    // path and branch are not asked for: core reads them from the task's own record.
    let string =
        |description: &str| serde_json::json!({"type": "string", "description": description});
    let strings = |description: &str| serde_json::json!({"type": "array", "items": {"type": "string"}, "description": description});
    let object = |properties: Value| {
        let required = properties
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        serde_json::json!({"type": "object", "properties": properties,
            "required": required, "additionalProperties": false})
    };
    let evidence = object(serde_json::json!({
        "control": string("What you mutated, in one line."),
        "expected_red": string("The exact name of the test expected to fail."),
        "captured_output": string("The failing output copied verbatim, at most 400 characters. Include the line that names the test (for Rust, the whole `thread '<test>' panicked at` line) and any other failures; never shorten it to the panic location."),
        "applied_evidence": string("The mutated path and the mutated line as that run printed it."),
        "outcome": {"type": "string", "enum": ["reddened", "undefended", "not_reached", "hung"],
            "description": "reddened: the named test failed and no other; undefended: the mutation ran and nothing failed; not_reached: the mutated code never ran; hung: the suite didn't finish."},
        "proof_id": string("Empty string unless the brief names a proof id to attach."), "obligation_id": string("Empty string unless the brief names an obligation to attach."),
    }));
    let schema = object(serde_json::json!({
        "status": {"type": "string", "enum": ["completed", "blocked", "failed"]},
        "changed_files": strings("Repo-relative paths you changed on purpose."),
        "commit_sha": string("For completed with changed files, commit first and give the full HEAD SHA, with the worktree clean. Files under .cortexkit/internal-docs/ and .cortexkit/scripts/ stay uncommitted: when they are your only changes, leave this empty and make no commit, not even an empty one. Otherwise it may be empty."),
        "verified": strings("Each check you ran with its result, or a skipped check with the reason."),
        "notes": strings("Assumptions, asks that changed the result, baseline failures, skipped checks, install details, and for blocked or failed the exact blocker and the next action."),
        "mutation_evidence": {"type": "array", "items": evidence,
            "description": "Empty unless the brief asks for mutation proofs; then one entry per proof."},
        "confidence": {"type": ["integer", "null"],
            "description": "An integer 0-100 for the delivery as it is, or null if you can't state one."},
        "least_confident": {"type": "array", "items": object(serde_json::json!({
            "path": string("Repo-relative path."),
            "hunk_or_symbol": string("The specific hunk or symbol."),
            "why": string("What may be wrong."),
        })), "description": "What a reviewer should inspect first; empty when nothing stands out."},
    }));
    // Strict providers (OpenAI) refuse a tool schema whose properties aren't all
    // required, so the submit tool keeps mutation_evidence required and an empty
    // list means "no proofs". The decoders still accept a declaration without it,
    // because the tag path and older runs never had to send it.
    schema
}

/// The claims both delivery paths require besides `status`. Empty arrays and a null
/// confidence are how a worker says it makes no such claim; a missing field is a
/// declaration that skipped the contract.
fn missing_required_claims(parsed: &Value) -> Result<(), String> {
    missing_claims_where(parsed, |_| true)
}

/// [`missing_required_claims`] for the claims `required` names; a claim it does not name
/// may be absent, but must still have its type when present. Mutation evidence is always
/// optional, including for runs launched with an older schema that required it.
fn missing_claims_where(parsed: &Value, required: impl Fn(&str) -> bool) -> Result<(), String> {
    for field in ["mutation_evidence", "least_confident"] {
        match parsed.get(field) {
            Some(Value::Array(_)) => {}
            Some(_) => return Err(format!("{field} is not an array")),
            None if field == "mutation_evidence" || !required(field) => {}
            None => {
                return Err(format!(
                    "{field} is missing (use [] when you make no such claim)"
                ))
            }
        }
    }
    match parsed.get("confidence") {
        Some(Value::Null) => Ok(()),
        Some(Value::Number(number)) if number.is_i64() || number.is_u64() => Ok(()),
        Some(_) => Err("confidence is not an integer or null".to_string()),
        None if !required("confidence") => Ok(()),
        None => Err("confidence is missing (use null when you can't state one)".to_string()),
    }
}

/// Decode a `submit_result` submission against `schema`, the schema its run was launched
/// with: except for optional mutation evidence, a claim is required only when that schema
/// requires it. Without a recorded schema the current contract applies. Any `artifacts`
/// the submission carries is ignored; the stored delivery takes the task's own worktree.
fn decode_submitted_declaration(
    parsed: &Value,
    schema: Option<&Value>,
) -> Result<MasonResult, String> {
    let Some(schema) = schema else {
        return decode_worker_declaration(parsed);
    };
    let result = decode_mason_result(parsed)?;
    let required = schema
        .get("required")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    missing_claims_where(parsed, |field| required.iter().any(|name| name == field))?;
    Ok(result)
}

/// Decode a worker's own declaration, from either delivery path: the block's shape and the
/// fields core reads are decoded first, then the required claims are checked. Core-written
/// records go through [`decode_mason_result`] alone.
fn decode_worker_declaration(parsed: &Value) -> Result<MasonResult, String> {
    // The block's own shape and status are named first; a valid status with a skipped claim
    // is named next.
    let result = decode_mason_result(parsed)?;
    missing_required_claims(parsed)?;
    Ok(result)
}

/// The runner's submitted declaration and validation report, retained even when the provider's
/// final assistant text cannot be read from the transcript.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MasonSubmission {
    pub run_id: String,
    pub started_at: i64,
    pub snapshotted_at: i64,
    pub report: Value,
}

// Recovery is driven by the normal drains cadence. Missing reports cannot suppress
// legacy declarations forever, but an actively running model is not a failed report read.
pub const MASON_REPORT_MAX_FAILURES: u32 = 5;
pub const MASON_REPORT_WAIT_MS: i64 = 120_000;
pub const MASON_REPORT_RETRY_MS: i64 = 10_000;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct MasonReportRetry {
    pub started_at: i64,
    pub last_attempt_at: i64,
    pub first_failure_at: Option<i64>,
    pub failures: u32,
    pub fallback_at: Option<i64>,
    pub nudged_at: Option<i64>,
}

/// Initial admission is journaled before started_at is assigned. Its independently proven
/// first-start marker permits that creation anchor only in the initial task window.
pub fn mason_run_in_task_window(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    run: &str,
    anchor: i64,
) -> bool {
    let start = task.started_at.unwrap_or(task.time_created);
    anchor >= start
        || (anchor >= task.time_created
            && state.mason_initial_run_id.as_deref() == Some(run)
            && state
                .mason_initial_started_at
                .is_some_and(|first_start| first_start >= start))
}

pub fn mason_submission_in_task_window(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    submission: &MasonSubmission,
) -> bool {
    mason_run_in_task_window(task, state, &submission.run_id, submission.started_at)
        && submission.snapshotted_at >= task.started_at.unwrap_or(task.time_created)
}

pub fn mason_report_fallback(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_report_fallback_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

pub(crate) fn mason_report_fallback_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    state.mason_report_retries.values().any(|retry| {
        retry.started_at >= task.started_at.unwrap_or(task.time_created)
            && retry.fallback_at.is_some()
    })
}

pub fn mason_legacy_result_required(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_legacy_result_required_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

fn mason_legacy_result_required_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    if !mason_report_fallback_with_state(task, state) {
        return false;
    }
    // mason_result_for_task refuses a captured failed submit_result before trying legacy text.
    // Keep submit_result available when mason_submissions holds that refusal so the worker
    // can correct it; only an unavailable result with no readable refusal uses a tool-free run.
    !state.mason_submissions.values().any(|submission| {
        mason_submission_in_task_window(task, state, submission)
            && crate::structured_output::RunReport::from_status_member(Some(&submission.report))
                .is_some_and(|report| {
                    report.submitted_reply().is_some()
                        || report
                            .invalid_submission(MASON_RESULT_CONTRACT.mode())
                            .is_some()
                })
    })
}

pub fn mason_report_captured(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    run: &str,
) -> bool {
    state.mason_submissions.get(run).is_some_and(|submission| {
        mason_submission_in_task_window(task, state, submission)
            && crate::structured_output::RunReport::from_status_member(Some(&submission.report))
                .is_some_and(|report| {
                    matches!(report.validation.as_str(), "failed" | "absent")
                        || report.submitted_reply().is_some()
                })
    })
}

pub fn mason_submit_tool_offered(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_submit_tool_offered_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

pub(crate) fn mason_submit_tool_offered_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    if let Some(offered) = state.mason_submit_tool {
        return offered && contract_agent(task.agent.as_deref()) == Some(ContractAgent::Mason);
    }
    if contract_agent(task.agent.as_deref()) != Some(ContractAgent::Mason) {
        return false;
    }
    state
        .last_send
        .as_ref()
        .is_some_and(send_offers_submit_tool)
        || state
            .status_run_id()
            .and_then(|run| state.run_sends.get(run))
            .is_some_and(send_offers_submit_tool)
}

/// Whether the newest send Broca received for this task asked it for the `submit_result`
/// tool. Mason's prompt is rendered for the run a send starts, so this is the contract that
/// prompt must describe: a send whose plan replaced the tool list, or a legacy send, starts
/// a run without the tool and the prompt then asks for the tag block. An ending run whose
/// send is no longer recorded has no answer, and the negotiated flag answers instead.
pub fn mason_submit_tool_sent(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<bool> {
    let state = crate::work_run_state::parse_llm_runner_run_state(task);
    newest_recorded_send(&state)
        .map(send_offers_submit_tool)
        .or(state.mason_submit_tool)
}

/// The newest send the run state holds for this task: the last send Broca took, else the
/// send of the run it last reported, else the newest journalled send or request.
fn newest_recorded_send<'a>(
    state: &'a crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<&'a crate::llm_runner_consumer::RecordedSend> {
    state
        .last_send
        .as_ref()
        .or_else(|| {
            state
                .status_run_id()
                .and_then(|run| state.run_sends.get(run))
        })
        .or_else(|| state.run_sends.values().next_back())
        .or_else(|| state.send_requests.values().next_back())
}

/// Whether a recorded send asked Broca for the `submit_result` tool.
fn send_offers_submit_tool(send: &crate::llm_runner_consumer::RecordedSend) -> bool {
    send.request
        .get(crate::structured_output::SEND_FIELD)
        .and_then(|contract| contract.get("mode"))
        .and_then(Value::as_str)
        == Some("submit_tool")
}

pub fn mason_submission_report(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<crate::structured_output::RunReport> {
    mason_submission_report_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

pub(crate) fn mason_submission_report_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<crate::structured_output::RunReport> {
    mason_submission_report_with_time(task, state).map(|(_, _, report)| report)
}

/// The submission a task's declaration is read from: its snapshot time, the run that made
/// it, and its report.
pub(crate) fn mason_submission_report_with_time(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<(i64, String, crate::structured_output::RunReport)> {
    let mut reports = state
        .mason_submissions
        .values()
        .filter(|submission| mason_submission_in_task_window(task, state, submission))
        .filter_map(|submission| {
            crate::structured_output::RunReport::from_status_member(Some(&submission.report))
                .map(|report| (submission.snapshotted_at, submission.run_id.clone(), report))
        })
        .collect::<Vec<_>>();
    // After a restart, an old run's report may be read after the current run's
    // report. If the current run supplied a declaration, its own report wins.
    reports.sort_by_key(|(at, run, _)| (state.current_run_id() == Some(run.as_str()), *at));
    // A later plain-text nudge has an absent report, not a withdrawal of a declaration.
    // Prefer the newest passed submission, then the newest failed one that needs a re-ask.
    reports
        .iter()
        .rev()
        .find(|(_, _, report)| report.submitted_reply().is_some())
        .or_else(|| {
            reports.iter().rev().find(|(_, _, report)| {
                report
                    .invalid_submission(MASON_RESULT_CONTRACT.mode())
                    .is_some()
            })
        })
        .cloned()
}

/// The `submit_result` schema the run that made a submission was launched with, as core
/// recorded its send. Broca validated the submission against that frozen schema, so a
/// worker launched by an older core is held to the claims that schema asked for, not to
/// the ones the current schema asks for. `None` when the run's send is no longer recorded.
fn submitted_run_schema(
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    run: &str,
) -> Option<Value> {
    let request = state
        .run_sends
        .get(run)
        .map(|send| &send.request)
        .or_else(|| match state.run_causes.get(run)? {
            crate::llm_runner_consumer::LlmRunnerRunCause::Core { send_id } => {
                state.send_requests.get(send_id).map(|send| &send.request)
            }
            _ => None,
        })?;
    request
        .get(crate::structured_output::SEND_FIELD)?
        .get("schema")
        .filter(|schema| schema.is_object())
        .cloned()
}

/// A declaration survives later turns in the same attempt, but cannot complete
/// their work while a run, queued turn, or parent answer still owns the session.
pub fn mason_declaration_ready(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_declaration_ready_with_state(&crate::work_run_state::parse_llm_runner_run_state(task))
}

pub(crate) fn mason_declaration_ready_with_state(
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    state.active_run_id.is_none()
        && !state.holds_completed_run()
        && state.pending_answer_ids.is_empty()
}

pub fn mason_submission_finishes_turn(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_submission_finishes_turn_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

pub(crate) fn mason_submission_finishes_turn_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    mason_declaration_ready_with_state(state)
        && mason_submission_report_with_state(task, state).is_some_and(|report| {
            report.submitted_reply().is_some()
                || report
                    .invalid_submission(MASON_RESULT_CONTRACT.mode())
                    .is_some()
        })
}

pub fn mason_reports_pending(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> bool {
    mason_reports_pending_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
    )
}

pub(crate) fn mason_reports_pending_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> bool {
    if mason_report_fallback_with_state(task, state) {
        return false;
    }
    state.mason_run_anchors.iter().any(|(run, anchor)| {
        mason_run_in_task_window(task, state, run, *anchor)
            && !mason_report_captured(task, state, run)
    })
}

/// A validated submit-tool answer takes precedence over all transcript text, including a
/// readable legacy declaration. Failed validation must not fall back to that text either.
fn mason_declaration_for_task(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    messages: &[CanonicalMessage],
    since: i64,
) -> Result<Option<(MasonResult, String)>, String> {
    use crate::structured_output::{declaration_source, ContractReply};

    let submission = mason_submission_report_with_time(task, state);
    if submission
        .as_ref()
        .is_some_and(|(snapshotted_at, _, _)| *snapshotted_at < since)
    {
        return Ok(None);
    }
    let report = submission.as_ref().map(|(_, _, report)| report);
    let source = declaration_source(report, MASON_RESULT_CONTRACT.mode());
    let (result, mut value) = match ContractReply::from_report(report, MASON_RESULT_CONTRACT.mode())
    {
        ContractReply::Invalid(invalid) => {
            return Err(invalid.detail);
        }
        ContractReply::Submitted(reply) => {
            let value: Value = serde_json::from_str(&reply).map_err(|error| error.to_string())?;
            let schema = submission
                .as_ref()
                .and_then(|(_, run, _)| submitted_run_schema(state, run));
            (
                decode_submitted_declaration(&value, schema.as_ref())?,
                value,
            )
        }
        ContractReply::Text | ContractReply::Absent => {
            let since = since.max(task.started_at.unwrap_or(task.time_created));
            let (result, refusal) = latest_mason_result_diagnosed_since(messages, since);
            if let Some(refusal) = refusal {
                return Err(refusal);
            }
            let Some(result) = result else {
                return Ok(None);
            };
            let block = latest_mason_result_block_since(messages, since)
                .expect("a parsed declaration has a text block");
            let value = mason_declaration_value(&block).expect("a parsed declaration has a value");
            (result, value)
        }
    };
    value["declaration_source"] = Value::String(source.into());
    bind_recorded_worktree(&mut value, task);
    Ok(Some((
        result,
        format!("{MASON_RESULT_OPEN}\n{value}\n{MASON_RESULT_CLOSE}"),
    )))
}

pub fn mason_result_for_task(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    messages: &[CanonicalMessage],
) -> (Option<MasonResult>, Option<String>) {
    mason_result_for_task_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
        messages,
    )
}

pub(crate) fn mason_result_for_task_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    messages: &[CanonicalMessage],
) -> (Option<MasonResult>, Option<String>) {
    match mason_declaration_for_task(task, state, messages, i64::MIN) {
        Ok(declaration) => (declaration.map(|(result, _)| result), None),
        Err(refusal) => (None, Some(refusal)),
    }
}

pub(crate) fn mason_completion_report_id_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    messages: &[CanonicalMessage],
) -> Option<String> {
    if let Some((_, run, report)) = mason_submission_report_with_time(task, state) {
        if report.submitted_reply().is_some() {
            return Some(format!("submit:{run}"));
        }
    }
    prefrontal_core::manager::canonical::TranscriptOrder::oldest_first(messages)
        .into_iter()
        .rev()
        .filter(|message| {
            message.role == "assistant"
                && !message.is_compaction
                && message.created_at >= task.started_at.unwrap_or(task.time_created)
        })
        .find_map(|message| {
            message.parts.iter().rev().find_map(|part| {
                let CanonicalPart::Text { text } = part else {
                    return None;
                };
                if !text.contains(MASON_RESULT_OPEN) {
                    return None;
                }
                latest_mason_result(std::slice::from_ref(message))?;
                Some(format!(
                    "text:{}:{:?}:{:?}:{}",
                    message.created_at,
                    message.message_id,
                    message.seq,
                    blake3::hash(text.as_bytes())
                ))
            })
        })
}

pub fn mason_delivery_for_task(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    messages: &[CanonicalMessage],
) -> Option<String> {
    mason_delivery_for_task_since(task, messages, i64::MIN)
}

pub fn mason_delivery_for_task_since(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    messages: &[CanonicalMessage],
    since: i64,
) -> Option<String> {
    mason_delivery_for_task_since_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
        messages,
        since,
    )
}

pub(crate) fn mason_delivery_for_task_since_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    messages: &[CanonicalMessage],
    since: i64,
) -> Option<String> {
    mason_declaration_for_task(task, state, messages, since)
        .ok()?
        .map(|(_, delivery)| delivery)
}

/// The worktree a delivery belongs to is core's own record, never the worker's claim. A
/// declaration's `artifacts` (older workers still send one) is ignored: the stored delivery
/// carries the task's recorded worktree there instead, in the shape core's own records use,
/// or no `artifacts` at all when the task has no worktree.
fn bind_recorded_worktree(
    value: &mut Value,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    object.remove("artifacts");
    let recorded = task
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok());
    if let Some(worktree) = recorded {
        object.insert(
            "artifacts".to_string(),
            serde_json::json!({
                "worktree_path": worktree.path,
                "branch": worktree.branch,
                "repo_path": worktree.repo_root,
                "base_sha": worktree.base_sha,
            }),
        );
    }
}

pub fn mason_nudge_text_for_task(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    failure: &MasonContractFailure,
    worktree: Option<&TaskWorktree>,
    observed_dirty_status: Option<&str>,
) -> String {
    mason_nudge_text_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
        failure,
        worktree,
        observed_dirty_status,
    )
}

pub(crate) fn mason_nudge_text_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    failure: &MasonContractFailure,
    worktree: Option<&TaskWorktree>,
    observed_dirty_status: Option<&str>,
) -> String {
    if mason_legacy_result_required_with_state(task, state) {
        return mason_nudge_text_with_why(failure, worktree, observed_dirty_status, Some(
            "core could not read back the declaration you submitted, and submit_result is no longer offered in this session",
        ));
    }
    if !mason_submit_tool_offered_with_state(task, state) {
        return mason_nudge_text_with_dirty_status(failure, worktree, observed_dirty_status);
    }
    let why = mason_submit_failure_detail(task, state, failure);
    let carried_guidance = carried_artifact_completion_guidance();
    mason_completion_nudge(&format!("Your task is not finalized yet. Call submit_result with your final declaration before you stop.\n\nWhy it was refused: {why}.\n\nBefore submitting, make sure verification commands have run. Commit tracked source and other uncarried changes; {carried_guidance}"))
}

/// Persist the same delivery protocol in stall diagnostics that the worker's nudge names.
pub fn mason_failure_reason_for_task(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    failure: &MasonContractFailure,
) -> String {
    mason_failure_reason_with_state(
        task,
        &crate::work_run_state::parse_llm_runner_run_state(task),
        failure,
    )
}

pub(crate) fn mason_failure_reason_with_state(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    failure: &MasonContractFailure,
) -> String {
    if matches!(failure, MasonContractFailure::MissingContract { .. })
        && mason_submit_tool_offered_with_state(task, state)
        && !mason_legacy_result_required_with_state(task, state)
    {
        return format!(
            "{}: {}",
            failure.kind(),
            mason_submit_failure_detail(task, state, failure)
        );
    }
    failure.reason()
}

fn mason_submit_failure_detail(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    failure: &MasonContractFailure,
) -> String {
    match failure {
        MasonContractFailure::MissingContract { refusal } => {
            let report = mason_submission_report_with_state(task, state);
            let detail = report
                .as_ref()
                .and_then(|report| report.invalid_submission(MASON_RESULT_CONTRACT.mode()))
                .map(|invalid| invalid.detail)
                .or_else(|| {
                    report
                        .as_ref()
                        .and_then(|report| report.submitted_reply())
                        .and(refusal.clone())
                });
            match detail {
                Some(detail) => format!("submit_result refused your declaration: {detail}"),
                None => "you did not call submit_result in this run".into(),
            }
        }
        _ => failure.reason(),
    }
}

/// Test helper: a task whose run submitted `value` through `submit_result` with `validation`.
/// Because the submit schema requires them, the helper fills missing `confidence` and
/// `least_confident` fields with `null` and `[]` before recording the
/// value; [`submitted_mason_task_as_sent`] records the value as given.
#[cfg(any(test, feature = "test-support"))]
pub fn submitted_mason_task(
    validation: &str,
    mut value: Value,
) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
    if let Some(object) = value.as_object_mut() {
        for (field, unstated) in [
            ("confidence", Value::Null),
            ("least_confident", serde_json::json!([])),
        ] {
            object.entry(field).or_insert(unstated);
        }
    }
    submitted_mason_task_as_sent(validation, value)
}

#[cfg(any(test, feature = "test-support"))]
pub fn submitted_mason_task_as_sent(
    validation: &str,
    value: Value,
) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
    let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
    state.latest_run_id = Some("run-mason".into());
    state.mason_run_anchors.insert("run-mason".into(), 1000);
    state.last_send = Some(crate::llm_runner_consumer::RecordedSend {
        send_id: "send-mason".into(),
        request: serde_json::json!({"structured_output": MASON_RESULT_CONTRACT.send_member()})
            .into(),
        project_root: None,
        scope: None,
    });
    state.mason_submissions.insert("run-mason".into(), MasonSubmission {
        run_id: "run-mason".into(),
        started_at: 1000,
        snapshotted_at: 1100,
        report: serde_json::json!({"mode": "submit_tool", "enforcement": "enforced", "validation": validation,
            "value": value, "errors": ["#/status: must be a string"]}),
    });
    prefrontal_core::manager::task_record::ManagerTaskRecord {
        agent: Some("mason".into()),
        substrate: Some("broca".into()),
        started_at: Some(1000),
        substrate_run_json: Some(serde_json::to_string(&state).unwrap()),
        ..Default::default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MasonContractFailure {
    /// No usable declaration in this run. `refusal` says why the newest result block that was
    /// found could not be read; `None` means no result block appeared at all.
    MissingContract {
        refusal: Option<String>,
    },
    WorktreeUninspectable {
        operation: &'static str,
    },
    WorktreeDirty {
        dirty_status: String,
    },
    NoCommitForDeclaredChanges {
        changed_files: Vec<String>,
    },
    CommittedChangesMissingChangedFiles {
        commit_sha: String,
        changed_paths: Vec<String>,
    },
    MissingCommitSha {
        changed_files: Vec<String>,
    },
    CommitShaMismatch {
        expected_head_sha: String,
        reported_commit_sha: String,
    },
}

impl MasonContractFailure {
    /// Short token for the soft-gate reason / logs.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::MissingContract { .. } => "missing_contract",
            Self::WorktreeUninspectable { .. } => "worktree_uninspectable",
            Self::WorktreeDirty { .. } => "worktree_dirty",
            Self::NoCommitForDeclaredChanges { .. } => "no_commit_for_declared_changes",
            Self::CommittedChangesMissingChangedFiles { .. } => {
                "committed_changes_missing_changed_files"
            }
            Self::MissingCommitSha { .. } => "missing_commit_sha",
            Self::CommitShaMismatch { .. } => "commit_sha_mismatch",
        }
    }

    /// The failure kind with its specific detail, for the task record and logs.
    pub fn reason(&self) -> String {
        let detail = match self {
            Self::MissingContract {
                refusal: Some(refusal),
            } => refusal.clone(),
            Self::MissingContract { refusal: None } => {
                format!("no {MASON_RESULT_OPEN} block was found in this run's replies")
            }
            Self::WorktreeUninspectable { operation } => {
                format!("the worktree {operation} could not be read")
            }
            Self::WorktreeDirty { dirty_status } => {
                format!("declared paths are uncommitted: {}", dirty_status.trim())
            }
            Self::NoCommitForDeclaredChanges { changed_files } => format!(
                "HEAD still equals the base commit while changed_files lists {}",
                changed_files.join(", ")
            ),
            Self::CommittedChangesMissingChangedFiles {
                commit_sha,
                changed_paths,
            } => format!(
                "commit {commit_sha} is after the base but changed_files is empty; tracked paths changed: {}",
                changed_paths.join(", ")
            ),
            Self::MissingCommitSha { .. } => {
                "HEAD is after the base but commit_sha is missing".to_string()
            }
            Self::CommitShaMismatch {
                expected_head_sha,
                reported_commit_sha,
            } => {
                format!("commit_sha {reported_commit_sha} does not match HEAD {expected_head_sha}")
            }
        };
        format!("{}: {detail}", self.kind())
    }
}

/// Extract the LAST `<alfonso_background_result>` JSON block from the assistant text parts of a
/// canonical transcript. Later blocks supersede earlier ones (a re-emitted contract after a
/// nudge is the one that counts).
pub fn latest_mason_result(messages: &[CanonicalMessage]) -> Option<MasonResult> {
    latest_mason_result_since(messages, i64::MIN)
}

/// `latest_mason_result` restricted to messages the host created at or after `run_started_at`.
/// A revived task (follow-up or resume) shares its session with every earlier run, and the host
/// returns the whole transcript, so an unscoped scan finds the previous run's declaration and
/// reads it as this run's. The comparison is on the declaring message's own creation time: when
/// the module copied the text is no evidence of which run wrote it.
pub fn latest_mason_result_since(
    messages: &[CanonicalMessage],
    run_started_at: i64,
) -> Option<MasonResult> {
    latest_mason_result_diagnosed_since(messages, run_started_at).0
}

/// `latest_mason_result_since` plus, when no block could be read, why the newest result block
/// in the run was refused. The reason is what lets a worker repair its declaration instead of
/// re-emitting the same malformed block after a generic reminder.
pub fn latest_mason_result_diagnosed_since(
    messages: &[CanonicalMessage],
    run_started_at: i64,
) -> (Option<MasonResult>, Option<String>) {
    let mut latest = None;
    let mut refusal = None;
    for text in assistant_texts_since(messages, run_started_at) {
        let scan = parse_mason_result_text(text, decode_worker_declaration);
        if let Some((parsed, _)) = scan.accepted {
            latest = Some(parsed);
            refusal = scan.refusal;
        } else if scan.refusal.is_some() {
            refusal = scan.refusal;
        }
    }
    if latest.is_some() {
        // A readable declaration satisfies the parse step; a later malformed block does not
        // replace it, so there is no refusal to report.
        refusal = None;
    } else if refusal.is_none() && reasoning_mentions_block(messages, run_started_at) {
        // Only reply text counts as a declaration; a block written while reasoning is never
        // read, and saying so is the repair the worker needs.
        refusal = Some(format!(
            "the block appeared only in your reasoning, not in your reply text; send it as reply text starting with {MASON_RESULT_OPEN}"
        ));
    }
    (latest, refusal)
}

/// Return the complete last valid Mason result block from assistant transcript text.
/// Persistence uses the tagged block rather than a parsed subset so work delivery retains
/// verification, artifact, and note fields that are not part of the contract decision.
pub fn latest_mason_result_block(messages: &[CanonicalMessage]) -> Option<String> {
    latest_mason_result_block_since(messages, i64::MIN)
}

/// `latest_mason_result_block` restricted to the current run: only assistant messages created
/// at or after `run_started_at` (see `latest_mason_result_since` for why the message's own time
/// is the fence).
pub fn latest_mason_result_block_since(
    messages: &[CanonicalMessage],
    run_started_at: i64,
) -> Option<String> {
    let mut latest = None;
    for text in assistant_texts_since(messages, run_started_at) {
        if let Some((_, block)) = parse_mason_result_text(text, decode_worker_declaration).accepted
        {
            latest = Some(block);
        }
    }
    latest
}

/// Place the delivery block into the stored result summary. The summary is the newest assistant
/// text; when it already holds the exact block it is kept as is. A repaired block never appears
/// verbatim in the transcript, so the unterminated original is replaced by the repaired one, and
/// downstream readers that need a closed block find one.
pub fn splice_result_block(summary: &str, block: &str) -> String {
    if summary.contains(block) {
        return summary.to_string();
    }
    if let Some(open) = summary.rfind(MASON_RESULT_OPEN) {
        if !summary[open..].contains(MASON_RESULT_CLOSE) {
            return format!("{}{}", &summary[..open], block);
        }
    }
    format!("{}\n\n{}", summary.trim_end(), block)
}

fn mutation_evidence(value: &Value) -> Option<Vec<MutationEvidence>> {
    let entries = value
        .get("mutation_evidence")
        .or_else(|| value.get("mutationEvidence"))
        .and_then(Value::as_array)?;
    Some(
        entries
            .iter()
            .filter_map(Value::as_object)
            .map(|entry| MutationEvidence {
                control: entry
                    .get("control")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                expected_red: entry
                    .get("expected_red")
                    .or_else(|| entry.get("expectedRed"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                captured_output: entry
                    .get("captured_output")
                    .or_else(|| entry.get("capturedOutput"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                applied_evidence: entry
                    .get("applied_evidence")
                    .or_else(|| entry.get("appliedEvidence"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string),
                outcome: entry
                    .get("outcome")
                    .and_then(Value::as_str)
                    .and_then(|outcome| match outcome {
                        "reddened" => Some(MutationEvidenceOutcome::Reddened),
                        "undefended" => Some(MutationEvidenceOutcome::Undefended),
                        "not_reached" => Some(MutationEvidenceOutcome::NotReached),
                        "hung" => Some(MutationEvidenceOutcome::Hung),
                        _ => None,
                    }),
                proof_id: entry
                    .get("proof_id")
                    .or_else(|| entry.get("proofId"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
                obligation_id: entry
                    .get("obligation_id")
                    .or_else(|| entry.get("obligationId"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
            })
            .collect(),
    )
}

fn least_confident(value: &Value) -> Option<Vec<LeastConfident>> {
    let entries = value.get("least_confident").and_then(Value::as_array)?;
    Some(
        entries
            .iter()
            .filter_map(Value::as_object)
            .map(|entry| LeastConfident {
                path: entry
                    .get("path")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                hunk_or_symbol: entry
                    .get("hunk_or_symbol")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
                why: entry
                    .get("why")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string(),
            })
            .collect(),
    )
}

/// The outcome of scanning one assistant text for result blocks.
#[derive(Default)]
struct ResultTextScan {
    /// The last readable block in the text and its stored form.
    accepted: Option<(MasonResult, String)>,
    /// Why the last unreadable block after `accepted` was refused, if there was one.
    refusal: Option<String>,
}

/// Decode a block's JSON into the contract fields, or say why it is not a declaration.
fn decode_mason_result(parsed: &Value) -> Result<MasonResult, String> {
    if !parsed.is_object() {
        return Err("the block's JSON is not an object".to_string());
    }
    let status = match parsed.get("status") {
        Some(Value::String(status))
            if matches!(status.as_str(), "completed" | "blocked" | "failed") =>
        {
            status.as_str()
        }
        Some(Value::String(status)) => {
            return Err(format!(
                "status {status:?} is not one of \"completed\", \"blocked\", \"failed\""
            ))
        }
        Some(other) => return Err(format!("status {other} is not a string")),
        None => return Err("status is missing".to_string()),
    };
    let changed_files = parsed
        .get("changed_files")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let commit_sha = parsed
        .get("commit_sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let confidence = parsed
        .get("confidence")
        .and_then(Value::as_u64)
        .filter(|value| *value <= 100)
        .map(|value| value as u8);
    Ok(MasonResult {
        status: status.to_string(),
        changed_files,
        commit_sha,
        mutation_evidence: mutation_evidence(parsed),
        confidence,
        least_confident: least_confident(parsed),
        repair: None,
    })
}

/// JSON strings may themselves contain result tags (for example a patch to this parser).
/// Locate framing after the complete JSON value, never inside a quoted patch or log.
fn json_close_offset(text: &str) -> Option<usize> {
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    stream.next()?.ok()?;
    let end = stream.byte_offset();
    let whitespace = text[end..].len() - text[end..].trim_start().len();
    text[end + whitespace..]
        .starts_with(MASON_RESULT_CLOSE)
        .then_some(end + whitespace)
}

pub fn declaration_value(text: &str) -> Option<Value> {
    let mut remaining = text;
    let mut latest = None;
    while let Some(open) = remaining.find(MASON_RESULT_OPEN) {
        let start = open + MASON_RESULT_OPEN.len();
        if let Some(close) = json_close_offset(&remaining[start..]) {
            latest = serde_json::from_str(&remaining[start..start + close]).ok();
            remaining = &remaining[start + close + MASON_RESULT_CLOSE.len()..];
        } else {
            remaining = &remaining[start..];
        }
    }
    latest
}

/// Intake follows the same last-readable-contract choice as completion, including repaired tags.
pub fn mason_declaration_value(text: &str) -> Option<Value> {
    let (_, block) = parse_mason_result_text(text, decode_mason_result).accepted?;
    serde_json::from_str(
        block
            .strip_prefix(MASON_RESULT_OPEN)?
            .strip_suffix(MASON_RESULT_CLOSE)?
            .trim(),
    )
    .ok()
}

/// The tag name without its brackets, for recognising blocks whose brackets were altered.
const MASON_RESULT_NAME: &str = "alfonso_background_result";
/// Appended to the refusal of an unreadable block whose opening tag sits inside a Markdown code
/// fence. A fenced block that reads as a declaration is still accepted; the fence is only named
/// when the block was refused for another reason, as a second thing to fix when resending.
const FENCED_BLOCK_NOTE: &str = "the block was also inside a code fence; send the corrected block unfenced, with the <alfonso_background_result> line outside any ``` or ~~~ fence";

/// Bracket spellings that look like `<` or `</` to a reader but are not the real tag. Workers
/// copy them from text that passed through a sanitizer (the wake renderer swaps `<` for U+2039)
/// or from HTML-escaped output.
const NEAR_MISS_OPENERS: &[(&str, &str)] = &[
    ("\u{2039}", "a U+2039 bracket"),
    ("&lt;", "an HTML-escaped &lt;"),
    ("\\u003c", "a JSON-escaped \\u003c"),
    ("\\u003C", "a JSON-escaped \\u003C"),
];
const NEAR_MISS_CLOSERS: &[&str] = &[">", "\u{203A}", "&gt;", "\\u003e", "\\u003E"];

/// Find a result tag whose opening bracket is a look-alike instead of `<`. `closing` selects
/// the `</...>` form. Returns the exact text found and how its bracket differs.
fn near_miss_tag(text: &str, closing: bool) -> Option<(String, &'static str)> {
    let slash = if closing { "/" } else { "" };
    let mut search = 0;
    while let Some(rel) = text[search..].find(MASON_RESULT_NAME) {
        let name_at = search + rel;
        search = name_at + MASON_RESULT_NAME.len();
        let Some(before) = text[..name_at].strip_suffix(slash) else {
            continue;
        };
        let Some((opener, what)) = NEAR_MISS_OPENERS
            .iter()
            .find(|(opener, _)| before.ends_with(opener))
        else {
            continue;
        };
        let closer = NEAR_MISS_CLOSERS
            .iter()
            .find(|closer| text[search..].starts_with(**closer))
            .copied()
            .unwrap_or("");
        return Some((format!("{opener}{slash}{MASON_RESULT_NAME}{closer}"), what));
    }
    None
}

/// A reply whose whole text is a JSON object carrying the tag inside one of its strings is a
/// runner that stored its provider response envelope instead of the reply text. Naming that
/// keeps the defect from reading as "no block found" to the worker and the chair.
fn provider_envelope_refusal(text: &str) -> Option<String> {
    fn field_holding_tag(value: &Value, key: Option<&str>) -> Option<String> {
        match value {
            Value::String(text) if text.contains(MASON_RESULT_NAME) => {
                Some(key.unwrap_or("string").to_string())
            }
            Value::Array(items) => items.iter().find_map(|item| field_holding_tag(item, key)),
            Value::Object(fields) => fields
                .iter()
                .find_map(|(name, field)| field_holding_tag(field, Some(name))),
            _ => None,
        }
    }
    let trimmed = text.trim();
    if !trimmed.starts_with('{') {
        return None;
    }
    let value = serde_json::from_str::<Value>(trimmed).ok()?;
    let field = field_holding_tag(&value, None)?;
    Some(format!(
        "the reply is a provider envelope (JSON) holding the block in its {field} field; this is a runner capture defect, not a malformed declaration; send the block again as plain reply text"
    ))
}

/// `decode` reads one block: [`decode_worker_declaration`] for a worker's transcript, or the
/// lenient [`decode_mason_result`] for a delivery core already stored.
fn parse_mason_result_text(
    text: &str,
    decode: fn(&Value) -> Result<MasonResult, String>,
) -> ResultTextScan {
    if let Some(refusal) = provider_envelope_refusal(text) {
        return ResultTextScan {
            accepted: None,
            refusal: Some(refusal),
        };
    }
    // Same offsets as `text`, with fenced code replaced by spaces: a real tag that is missing
    // here sits inside a fence.
    let unfenced = crate::markdown_code::mask_fenced_code(text);
    let mut scan = ResultTextScan::default();
    let mut remaining = text;
    while let Some(open) = remaining.find(MASON_RESULT_OPEN) {
        let after_open = open + MASON_RESULT_OPEN.len();
        let open_in_text = text.len() - remaining.len() + open;
        let fenced = !unfenced[open_in_text..].starts_with(MASON_RESULT_OPEN);
        let refuse = |reason: String| {
            Some(if fenced {
                format!("{reason}; {FENCED_BLOCK_NOTE}")
            } else {
                reason
            })
        };
        let Some(close_offset) = json_close_offset(&remaining[after_open..])
            .or_else(|| remaining[after_open..].find(MASON_RESULT_CLOSE))
        else {
            // Workers sometimes end the reply without the closing tag. The block is still
            // accepted when everything after the opening tag is exactly one declaration; any
            // trailing prose, second object or malformed JSON keeps it refused, with the reason.
            let rest = remaining[after_open..].trim();
            match serde_json::from_str::<Value>(rest) {
                Ok(mut value) => match decode(&value) {
                    Ok(mut result) => {
                        result.repair = Some(RESULT_REPAIR_MISSING_CLOSE_TAG);
                        if let Some(object) = value.as_object_mut() {
                            object.insert(
                                "result_repair".to_string(),
                                Value::String(RESULT_REPAIR_MISSING_CLOSE_TAG.to_string()),
                            );
                        }
                        let json =
                            serde_json::to_string(&value).unwrap_or_else(|_| rest.to_string());
                        scan.accepted = Some((
                            result,
                            format!("{MASON_RESULT_OPEN}\n{json}\n{MASON_RESULT_CLOSE}"),
                        ));
                        scan.refusal = None;
                    }
                    Err(reason) => {
                        scan.refusal = refuse(format!(
                            "the block has no closing {MASON_RESULT_CLOSE} tag, and {reason}"
                        ));
                    }
                },
                Err(error) => {
                    scan.refusal = refuse(match near_miss_tag(rest, true) {
                        Some((found, what)) => format!(
                            "the block is closed with {found}, which uses {what} in place of <; close it with plain {MASON_RESULT_CLOSE}"
                        ),
                        None => format!(
                            "the block has no closing {MASON_RESULT_CLOSE} tag, and the text after the opening tag is not exactly one JSON object ({error})"
                        ),
                    });
                }
            }
            break;
        };
        let close = after_open + close_offset;
        let raw = remaining[after_open..close].trim();
        let mut advance = after_open;
        match serde_json::from_str::<Value>(raw) {
            Ok(parsed) => match decode(&parsed) {
                Ok(result) => {
                    let block_end = close + MASON_RESULT_CLOSE.len();
                    scan.accepted = Some((result, remaining[open..block_end].to_string()));
                    scan.refusal = None;
                    advance = block_end;
                }
                Err(reason) => scan.refusal = refuse(reason),
            },
            Err(error) => {
                scan.refusal = refuse(format!(
                    "the JSON inside the result block does not parse ({error})"
                ));
            }
        }
        remaining = &remaining[advance..];
    }
    if scan.accepted.is_none() && scan.refusal.is_none() {
        // No real opening tag in this text; a look-alike one is still a declaration attempt
        // and gets a refusal naming the wrong bracket instead of "no block found".
        scan.refusal = near_miss_tag(text, false).map(|(found, what)| {
            format!(
                "found {found}, which uses {what} in place of <; send it with plain < and >, as {MASON_RESULT_OPEN} ... {MASON_RESULT_CLOSE}"
            )
        });
    }
    scan
}

/// The observed git state of the task worktree, read by the caller (bounded git I/O on the
/// blocking pool) so this decision stays pure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeObservation {
    /// `git status --porcelain` output; `None` = the read failed.
    pub dirty_status: Option<String>,
    /// The worktree HEAD sha (with the branch-ref fallback for a reclaimed directory);
    /// `None` = unresolvable.
    pub head_sha: Option<String>,
    /// Paths changed between the base and HEAD trees when an empty changed_files declaration
    /// needs checking; `None` means that bounded Git observation failed.
    pub tracked_tree_paths: Option<Vec<String>>,
    /// True when the worktree DIRECTORY is absent (reclaimed): the branch tip is the truth and
    /// the backstop auto-committed any dirty state before reclaiming, so "dirty" cannot apply.
    pub directory_missing: bool,
}

/// A satisfied mason contract. Unrelated dirty paths are harvestable caveats, not refusals.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MasonContractOk {
    pub stray_dirty_paths: Vec<String>,
}

/// Split porcelain dirtiness into declared-set failures versus unrelated leftover paths.
///
/// Only a declared `changed_files` path that is still uncommitted can refuse completion.
/// Other dirty paths stay on the delivery as `stray_dirty_paths` so review can see them
/// without parking a finished report.
pub fn classify_declared_set_dirtiness(
    dirty_status: &str,
    declared_files: &[String],
) -> (String, Vec<String>) {
    let mut declared_lines = Vec::new();
    let mut stray_paths = Vec::new();
    for line in dirty_status.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let paths = porcelain_line_paths(line);
        if paths
            .iter()
            .any(|path| path_is_declared(path, declared_files))
        {
            declared_lines.push(line.to_string());
        } else {
            for path in paths {
                if !path.is_empty() && !stray_paths.iter().any(|existing| existing == &path) {
                    stray_paths.push(path);
                }
            }
        }
    }
    (declared_lines.join("\n"), stray_paths)
}

/// How an empty/absent `commit_sha` on a completed declaration is settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyCommitShaDecision {
    /// Gitignored-only, carried-artifact-only, or clean report-only tree: complete without a commit.
    CommitlessReport,
    /// Real uncommitted source changes: nudge for a commit before delivery.
    DeclaredUncommitted,
}

/// Gitignored-only paths, settlement-carried artifacts, or a clean worktree complete as a
/// commitless report; other uncommitted changes need a contract nudge before delivery.
pub fn empty_commit_sha_decision(
    worktree_clean: bool,
    all_changed_files_gitignored: bool,
    carried_only_artifacts: bool,
) -> EmptyCommitShaDecision {
    if all_changed_files_gitignored || carried_only_artifacts || worktree_clean {
        EmptyCommitShaDecision::CommitlessReport
    } else {
        EmptyCommitShaDecision::DeclaredUncommitted
    }
}

/// Whether declared artifact changes and all remaining dirt are confined to settlement-carried
/// roots. Those files are copied from the worker checkout, so committing them would be incorrect.
pub fn carried_artifact_changes_are_commitless(
    changed_files: &[String],
    dirty_status: &str,
) -> bool {
    !changed_files.is_empty()
        && changed_files.iter().all(|path| is_carried_root_path(path))
        && dirty_status_only_contains_carried_paths(dirty_status)
}

/// Check every path in Git's porcelain status against the roots the settlement copier carries.
pub fn dirty_status_only_contains_carried_paths(dirty_status: &str) -> bool {
    let mut found_path = false;
    for line in dirty_status.lines().filter(|line| !line.trim().is_empty()) {
        let paths = porcelain_line_paths(line);
        if paths.is_empty()
            || paths
                .iter()
                .any(|path| path.is_empty() || !is_carried_root_path(path))
        {
            return false;
        }
        found_path = true;
    }
    found_path
}

/// Tell workers which files settlement carries without maintaining a second list of roots.
pub fn carried_artifact_completion_guidance() -> String {
    let roots = crate::internal_docs::CARRIED_ROOTS
        .iter()
        .map(|root| format!("`{root}/`"))
        .collect::<Vec<_>>()
        .join(" and ");
    format!(
        "Leave files under {roots} uncommitted because settlement carries them from the worker checkout. If those are your only changed paths, submit a completed commitless report with commit_sha set to an empty string. Commit tracked source or other uncarried changes as usual."
    )
}

/// Stamp the last Mason result block with the commitless-report delivery arm so work(show) can see it.
pub fn inject_delivery_arm(text: &str, source: &str, arm: &str) -> String {
    let Some(open) = text.rfind(MASON_RESULT_OPEN) else {
        return text.to_string();
    };
    let start = open + MASON_RESULT_OPEN.len();
    let Some(rel_close) = text[start..].find(MASON_RESULT_CLOSE) else {
        return text.to_string();
    };
    let json_str = text[start..start + rel_close].trim();
    let Ok(mut value) = serde_json::from_str::<Value>(json_str) else {
        return text.to_string();
    };
    let Some(object) = value.as_object_mut() else {
        return text.to_string();
    };
    object.insert(
        "delivery_source".to_string(),
        Value::String(source.to_string()),
    );
    object.insert("completion_arm".to_string(), Value::String(arm.to_string()));
    let Ok(rewritten) = serde_json::to_string(&value) else {
        return text.to_string();
    };
    format!(
        "{}{}{}",
        &text[..start],
        rewritten,
        &text[start + rel_close..]
    )
}

fn stray_dirty_result_block(text: &str) -> Option<(std::ops::Range<usize>, Value)> {
    let open = text.rfind(MASON_RESULT_OPEN)?;
    let start = open + MASON_RESULT_OPEN.len();
    let range = start..start + text[start..].find(MASON_RESULT_CLOSE)?;
    let value: Value = serde_json::from_str(text[range.clone()].trim()).ok()?;
    value.is_object().then_some((range, value))
}

pub(crate) fn can_inject_stray_dirty_paths(text: &str) -> bool {
    stray_dirty_result_block(text).is_some()
}

/// Rewrite the last Mason result block so harvest-time leftover dirt is a durable caveat.
pub fn inject_stray_dirty_paths(text: &str, stray: &[String]) -> String {
    if stray.is_empty() {
        return text.to_string();
    }
    let Some((range, Value::Object(mut object))) = stray_dirty_result_block(text) else {
        return text.to_string();
    };
    object.insert(
        "stray_dirty_paths".to_string(),
        Value::Array(stray.iter().cloned().map(Value::String).collect()),
    );
    let Ok(rewritten) = serde_json::to_string(&object) else {
        return text.to_string();
    };
    format!(
        "{}{}{}",
        &text[..range.start],
        rewritten,
        &text[range.end..]
    )
}

fn porcelain_line_paths(line: &str) -> Vec<String> {
    let line = line.trim_end();
    let bytes = line.as_bytes();
    // Porcelain is `XY PATH`. `git()` trims the whole status blob, which eats the leading
    // space of an unstaged ` Y path` line and leaves `Y path`. Keep both shapes.
    let path_start = if bytes.len() >= 4 && bytes[2] == b' ' {
        3
    } else if bytes.len() >= 3 && bytes[1] == b' ' {
        2
    } else {
        return Vec::new();
    };
    let rest = &line[path_start..];
    if let Some((from, to)) = rest.split_once(" -> ") {
        vec![unquote_porcelain_path(from), unquote_porcelain_path(to)]
    } else {
        vec![unquote_porcelain_path(rest)]
    }
}

pub fn declared_uncommitted_nudge(dirty_status: &str) -> Option<String> {
    let mut paths = Vec::new();
    for path in dirty_status.lines().flat_map(porcelain_line_paths) {
        if !is_carried_root_path(&path) && !paths.contains(&path) {
            paths.push(path);
        }
    }
    // Carried artifacts must stay uncommitted. If no source path was observed,
    // do not instruct the worker to commit carried artifacts.
    if paths.is_empty() {
        return None;
    }
    let mut listed = paths
        .iter()
        .take(10)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > 10 {
        listed.push_str(&format!(", and {} more", paths.len() - 10));
    }
    let (verb, them) = if paths.len() == 1 {
        ("has", "it")
    } else {
        ("have", "them")
    };
    Some(format!("You reported done, but {listed} still {verb} uncommitted changes, and a delivery needs a commit. Commit {them}, then submit your report again."))
}

/// Git quotes a pathname (`core.quotePath`, on by default) whenever it holds a
/// byte outside printable ASCII, encoding each one as a `\nnn` octal escape plus
/// the usual C escapes. Decoding only `\"` and `\\` left those escapes standing as
/// literal text, so a declared `実装.rs` arrived here as `\345\256\237...` and
/// compared unequal to itself: the declared-dirt check saw unrelated dirt, which
/// the contract ALLOWS, and completion was granted for an implementation that was
/// never committed. The drift reader and evidence gate read raw bytes instead;
/// this reader keeps its text surface and decodes the grammar Git actually emits.
pub(crate) fn unquote_porcelain_path(path: &str) -> String {
    let path = path.trim();
    if path.len() < 2 || !path.starts_with('"') || !path.ends_with('"') {
        return path.to_string();
    }
    let inner = path[1..path.len() - 1].as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(inner.len());
    let mut index = 0;
    while index < inner.len() {
        let byte = inner[index];
        index += 1;
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let Some(&escape) = inner.get(index) else {
            out.push(b'\\');
            break;
        };
        index += 1;
        match escape {
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(0x0b),
            b'"' => out.push(b'"'),
            b'\\' => out.push(b'\\'),
            b'0'..=b'7' => {
                // `\nnn`, one to three octal digits, one byte of a UTF-8 sequence.
                let mut value = u32::from(escape - b'0');
                for _ in 0..2 {
                    match inner.get(index) {
                        Some(&digit @ b'0'..=b'7') => {
                            value = value * 8 + u32::from(digit - b'0');
                            index += 1;
                        }
                        _ => break,
                    }
                }
                out.push(value as u8);
            }
            other => {
                // Not a grammar we know: keep both bytes rather than inventing one.
                out.push(b'\\');
                out.push(other);
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn normalize_repo_path(path: &str) -> String {
    path.trim().trim_start_matches("./").replace('\\', "/")
}

fn is_carried_root_path(path: &str) -> bool {
    crate::internal_docs::is_carried_path(&normalize_repo_path(path))
}

fn path_is_declared(path: &str, declared: &[String]) -> bool {
    let path = normalize_repo_path(path);
    declared
        .iter()
        .any(|declared| normalize_repo_path(declared) == path)
}

/// Determine whether the declaration requires a Git observation before checking the worktree.
pub(crate) fn mason_worktree_for_observation<'a>(
    result: Option<&'a MasonResult>,
    worktree: Option<&'a TaskWorktree>,
) -> Result<Option<(&'a MasonResult, &'a TaskWorktree)>, MasonContractFailure> {
    let Some(parsed) = result else {
        return Err(MasonContractFailure::MissingContract { refusal: None });
    };
    if parsed.status != "completed" {
        return Ok(None); // blocked/failed are legitimate terminal states.
    }
    Ok(worktree
        .filter(|wt| !wt.base_sha.is_empty())
        .map(|wt| (parsed, wt)))
}

/// The pure mason contract decision (parity with TS `checkMasonFinalization`).
///
/// Dirtiness is evaluated against the declared `changed_files` set. A declared path that is
/// still uncommitted refuses completion; unrelated dirty paths are returned as caveats so a
/// committed report can harvest instead of sitting in the completion sweep forever.
pub fn check_mason_contract(
    result: Option<&MasonResult>,
    worktree: Option<&TaskWorktree>,
    observe: impl FnOnce() -> WorktreeObservation,
) -> Result<MasonContractOk, MasonContractFailure> {
    let Some((parsed, wt)) = mason_worktree_for_observation(result, worktree)? else {
        return Ok(MasonContractOk::default());
    };
    let obs = observe();
    let dirty = match (&obs.dirty_status, obs.directory_missing) {
        // Reclaimed directory: the janitor auto-WIP-committed before reclaiming, so the branch
        // tip is authoritative and clean-by-construction.
        (None, true) => String::new(),
        (None, false) => {
            return Err(MasonContractFailure::WorktreeUninspectable {
                operation: "status",
            })
        }
        (Some(s), _) => s.clone(),
    };
    let (declared_dirty, stray_dirty_paths) =
        classify_declared_set_dirtiness(&dirty, &parsed.changed_files);
    if !declared_dirty.trim().is_empty() {
        return Err(MasonContractFailure::WorktreeDirty {
            dirty_status: declared_dirty,
        });
    }
    let Some(head) = obs.head_sha else {
        return Err(MasonContractFailure::WorktreeUninspectable { operation: "head" });
    };
    if head == wt.base_sha {
        if !parsed.changed_files.is_empty() {
            return Err(MasonContractFailure::NoCommitForDeclaredChanges {
                changed_files: parsed.changed_files.clone(),
            });
        }
        return Ok(MasonContractOk { stray_dirty_paths });
    }
    let Some(reported) = &parsed.commit_sha else {
        return Err(MasonContractFailure::MissingCommitSha {
            changed_files: parsed.changed_files.clone(),
        });
    };
    if reported != &head {
        return Err(MasonContractFailure::CommitShaMismatch {
            expected_head_sha: head,
            reported_commit_sha: reported.clone(),
        });
    }
    if parsed.changed_files.is_empty() {
        let Some(changed_paths) = obs.tracked_tree_paths else {
            return Err(MasonContractFailure::WorktreeUninspectable {
                operation: "base-to-HEAD diff",
            });
        };
        if !changed_paths.is_empty() {
            return Err(MasonContractFailure::CommittedChangesMissingChangedFiles {
                commit_sha: reported.clone(),
                changed_paths,
            });
        }
    }
    Ok(MasonContractOk { stray_dirty_paths })
}

/// The detail an exhausted contract ladder gives the parent, including the last refusal.
pub fn contract_exhausted_error(refusal: Option<&str>) -> String {
    const SUMMARY: &str =
        "finished without meeting its finalization contract after repeated nudges";
    match refusal {
        Some(refusal) => format!("{SUMMARY}; last refusal: {refusal}"),
        None => SUMMARY.to_string(),
    }
}

// ── nudge texts (legacy wordings, condensed to the load-bearing instructions) ─

/// Parent answers are free-form text, not a typed hold/approval decision. Let the worker
/// interpret its parent's instruction and reopen the blocking ask rather than guessing from
/// keywords ("do not hold" and "hold" must not become the same lifecycle signal).
pub fn mason_completion_nudge(text: &str) -> String {
    format!(
        "If your parent told you to hold or you need to wait for parent approval, do not commit or emit a final declaration. File an ask to wait for approval, or keep the existing ask open; never end the turn idle while waiting. An open blocking parent ask is the sanctioned waiting state that completion nudges respect. If the ask call's bounded wait ends first, keep that ask open and await the answer, without filing a duplicate.\n\nOtherwise, follow these completion instructions:\n{text}"
    )
}

pub fn mason_nudge_text(failure: &MasonContractFailure, worktree: Option<&TaskWorktree>) -> String {
    let observed_dirty_status = match failure {
        MasonContractFailure::WorktreeDirty { dirty_status } => Some(dirty_status.as_str()),
        _ => None,
    };
    mason_nudge_text_with_dirty_status(failure, worktree, observed_dirty_status)
}

pub fn mason_nudge_text_with_dirty_status(
    failure: &MasonContractFailure,
    worktree: Option<&TaskWorktree>,
    observed_dirty_status: Option<&str>,
) -> String {
    mason_nudge_text_with_why(failure, worktree, observed_dirty_status, None)
}

fn mason_nudge_text_with_why(
    failure: &MasonContractFailure,
    worktree: Option<&TaskWorktree>,
    observed_dirty_status: Option<&str>,
    missing_why: Option<&str>,
) -> String {
    let wt_path = worktree.map(|w| w.path.as_str()).unwrap_or("the worktree");
    let text = match failure {
        MasonContractFailure::WorktreeUninspectable { operation } => format!(
            r#"Your task is not finalized yet. The background manager could not inspect the task worktree {op}, so it cannot verify that the successful result is mergeable.

Steps to finalize:
1. Restore access to the worktree and run `git status --porcelain` inside {wt_path}.
2. Commit tracked source or other uncarried changes, but leave settlement-carried artifact files uncommitted. {carried_guidance}
3. Re-emit one valid {MASON_RESULT_OPEN} JSON block. Include the full HEAD commit_sha for committed source changes; use an empty commit_sha when the only changed paths are settlement-carried artifacts.

If you cannot inspect or repair the worktree, emit the block with status "blocked" or status "failed" and explain why in notes."#,
            op = match *operation {
                "status" => "status",
                "head" => "HEAD commit",
                "base-to-HEAD diff" => "base-to-HEAD tree diff",
                _ => "Git state",
            },
            carried_guidance = carried_artifact_completion_guidance(),
        ),
        MasonContractFailure::WorktreeDirty { dirty_status } => {
            let full_dirty_status = observed_dirty_status.unwrap_or(dirty_status);
            let dirty_instructions = if dirty_status_only_contains_carried_paths(full_dirty_status) {
                format!(
                    "The only uncommitted paths are in settlement-carried artifact roots. Do not stage or commit these files. If the declared changed paths are also confined to these roots, a completed commitless report is accepted. {}",
                    carried_artifact_completion_guidance()
                )
            } else {
                format!(
                    "Commit tracked source and other uncarried changes, but leave settlement-carried artifact files uncommitted. {}",
                    carried_artifact_completion_guidance()
                )
            };
            format!(
                r#"Your task is not finalized yet because the worktree has uncommitted changes.

Steps to finalize:
1. Run the verification commands required by the prompt (typecheck, tests, build as applicable). Stop and report status "failed" if any fail.
2. {dirty_instructions}
3. Re-emit one valid {MASON_RESULT_OPEN} JSON block. Include the full HEAD commit_sha for committed source changes; use an empty commit_sha only when all reported changes are settlement-carried artifacts.

Dirty entries from the worktree right now:
```text
{dirty}
```

If you cannot finish cleanly, emit the block with status "blocked" or status "failed" and explain why in notes."#,
                dirty = full_dirty_status.trim(),
            )
        },
        MasonContractFailure::NoCommitForDeclaredChanges { changed_files } => format!(
            r#"Your final result declares changed files but the worktree HEAD still matches the base commit, so nothing was committed. The background manager cannot finalize this task.

Declared changed files:
{files}

Steps to finalize:
1. Commit tracked source or other uncarried changes, but leave settlement-carried artifact files uncommitted. {carried_guidance}
2. Re-run any verification commands needed.
3. Re-emit a valid {MASON_RESULT_OPEN} block with the actual changed paths and the full HEAD commit_sha for committed source changes.

If the actual change set is empty, set status "blocked" or status "completed" with an empty changed_files and explain in notes."#,
            files = changed_files
                .iter()
                .map(|file| format!("- {file}"))
                .collect::<Vec<_>>()
                .join("\n"),
            carried_guidance = carried_artifact_completion_guidance(),
        ),
        MasonContractFailure::MissingCommitSha { changed_files } => format!(
            "Your final result {summary}, but the final JSON is missing top-level commit_sha. The background manager cannot finalize this task because the caller needs a concrete commit to merge or cherry-pick.\n\nSteps to finalize:\n1. Run `git rev-parse HEAD` inside {wt_path}.\n2. Re-emit a valid {MASON_RESULT_OPEN} block with top-level commit_sha set to that full HEAD SHA. If the commit changed files, correct changed_files instead of leaving it empty.",
            summary = if changed_files.is_empty() {
                "reports no changed files, but the worktree HEAD contains commits after the base"
            } else {
                "declares changed files and the worktree has a commit after the base"
            },
        ),
        MasonContractFailure::CommittedChangesMissingChangedFiles { commit_sha, changed_paths } => format!(
            "Your final result reports commit_sha \"{commit_sha}\", and the task worktree HEAD has tracked changes after the base, but changed_files is empty. The background manager cannot finalize a successful changed task without the concrete changed file list.\n\nTracked paths changed:\n{changed_paths}\n\nSteps to finalize:\n1. Re-emit a valid {MASON_RESULT_OPEN} block with changed_files set to the actual changed paths and commit_sha set to the full HEAD SHA.",
            changed_paths = changed_paths.iter().map(|path| format!("- {path}")).collect::<Vec<_>>().join("\n"),
        ),
        MasonContractFailure::CommitShaMismatch { expected_head_sha, reported_commit_sha } => format!(
            "Your final result reports commit_sha \"{reported_commit_sha}\", but the task worktree HEAD is \"{expected_head_sha}\". The background manager cannot finalize this task because the reported integration commit does not match the worktree.\n\nSteps to finalize:\n1. Confirm the intended commit with `git rev-parse HEAD` inside {wt_path}.\n2. Re-emit a valid {MASON_RESULT_OPEN} block with top-level commit_sha set to the exact full HEAD SHA.",
        ),
        MasonContractFailure::MissingContract { refusal } => format!(
            "Your task is not finalized yet. The background manager requires a valid final {MASON_RESULT_OPEN} JSON block before it can mark this task complete.\n\nWhy it was refused: {why}.\n\nBefore emitting the block, make sure verification commands have run. Commit tracked source and other uncarried changes; {carried_guidance}\n\nThe block must be valid JSON and include at least:\n- status: \"completed\", \"blocked\", or \"failed\"\n- changed_files: array\n- commit_sha: full HEAD SHA for committed changes, or an empty string for a commitless report\n- verified: array\n- notes: array\n- confidence: an integer 0-100, or null\n- least_confident: array, [] when nothing stands out\n\nUse exactly this wrapper:\n{MASON_RESULT_OPEN}\n{{\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\",\"verified\":[],\"notes\":[],\"confidence\":null,\"least_confident\":[]}}\n{MASON_RESULT_CLOSE}",
            carried_guidance = carried_artifact_completion_guidance(),
            why = missing_why.map(str::to_string).unwrap_or_else(|| match refusal {
                Some(refusal) => format!("your last result block was not accepted: {refusal}"),
                None => format!("no {MASON_RESULT_OPEN} block was found in your replies for this run"),
            }),
        ),
    };
    mason_completion_nudge(&text)
}

fn reasoning_mentions_block(messages: &[CanonicalMessage], run_started_at: i64) -> bool {
    prefrontal_core::manager::canonical::TranscriptOrder::oldest_first(messages)
        .into_iter()
        .filter(|m| m.role == "assistant" && !m.is_compaction && m.created_at >= run_started_at)
        .flat_map(|m| m.parts.iter())
        .any(|p| {
            matches!(
                p,
                prefrontal_core::manager::canonical::CanonicalPart::Reasoning { text }
                    if text.contains(MASON_RESULT_OPEN)
            )
        })
}

fn assistant_texts_since(
    messages: &[CanonicalMessage],
    run_started_at: i64,
) -> impl Iterator<Item = &str> {
    prefrontal_core::manager::canonical::TranscriptOrder::oldest_first(messages)
        .into_iter()
        .filter(move |m| {
            m.role == "assistant" && !m.is_compaction && m.created_at >= run_started_at
        })
        .flat_map(|m| m.parts.iter())
        .filter_map(|p| match p {
            prefrontal_core::manager::canonical::CanonicalPart::Text { text } => {
                Some(text.as_str())
            }
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::CanonicalPart;

    // Git quotes any pathname holding a byte outside printable ASCII. A declared
    // file whose escapes were not decoded compared unequal to itself, so it landed
    // in the STRAY bucket, which the contract allows, and completion was granted
    // for an implementation that was never committed.
    #[test]
    fn a_quoted_declared_path_is_the_declared_path() {
        // Exactly what `git status --porcelain` prints for these names.
        assert_eq!(
            porcelain_line_paths(r#"?? "\345\256\237\350\243\205.rs""#),
            vec!["実装.rs".to_string()],
            "octal escapes are UTF-8 bytes, not path characters"
        );
        assert!(
            path_is_declared(
                &porcelain_line_paths(r#"?? "\345\256\237\350\243\205.rs""#)[0],
                &["実装.rs".to_string()]
            ),
            "a declared non-ASCII file must match its own status line"
        );
        // An ASCII control that must keep working unchanged.
        assert_eq!(
            porcelain_line_paths("?? implementation.rs"),
            vec!["implementation.rs".to_string()]
        );
        // The other escapes Git emits, including a rename pair.
        assert_eq!(
            porcelain_line_paths(r#"R  "old\tname.rs" -> "new\"quoted\".rs""#),
            vec!["old\tname.rs".to_string(), "new\"quoted\".rs".to_string()]
        );
        // An unknown escape keeps both bytes rather than inventing one.
        assert_eq!(
            porcelain_line_paths(r#"?? "od\d.rs""#),
            vec![r"od\d.rs".to_string()]
        );
    }

    fn msg(role: &str, text: &str) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: role.into(),
            parts: vec![CanonicalPart::Text { text: text.into() }],
            created_at: 1_000,
            completed_at: None,
            seq: None,
            is_compaction: false,
            error: None,
        }
    }

    #[test]
    fn submitted_mason_declaration_is_accepted_without_text() {
        let task = submitted_mason_task(
            "passed",
            serde_json::json!({"mutation_evidence": [], "confidence": null, "least_confident": [], "status": "completed", "changed_files": [], "notes": ["submitted"]}),
        );
        let (result, refusal) = mason_result_for_task(&task, &[]);
        assert_eq!(result.unwrap().status, "completed");
        assert_eq!(refusal, None);
        assert!(check_mason_contract(
            mason_result_for_task(&task, &[]).0.as_ref(),
            None,
            || unreachable!()
        )
        .is_ok());
        let delivery = mason_delivery_for_task(&task, &[]).unwrap();
        let value = mason_declaration_value(&delivery).unwrap();
        assert_eq!(value["declaration_source"], "submit_tool");
        assert_eq!(value["notes"][0], "submitted");
    }

    fn full_declaration() -> Value {
        serde_json::json!({"status": "blocked", "changed_files": [], "commit_sha": "",
            "verified": [], "notes": ["declared"], "mutation_evidence": [],
            "confidence": null, "least_confident": []})
    }

    fn with_recorded_worktree(
        mut task: prefrontal_core::manager::task_record::ManagerTaskRecord,
    ) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
        task.worktree_json = Some(serde_json::to_string(&wt()).unwrap());
        task
    }

    /// The submit schema no longer asks for `artifacts`: a declaration without it is accepted,
    /// and the stored delivery carries the worktree and branch from core's own task record.
    #[test]
    fn a_submission_without_artifacts_is_accepted_and_core_records_its_own_worktree() {
        let schema = mason_result_schema();
        assert!(schema["properties"].get("artifacts").is_none(), "{schema}");
        let required: Vec<_> = schema["required"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        for field in ["confidence", "least_confident"] {
            assert!(required.contains(&field), "{field} is required");
        }
        assert!(!required.contains(&"artifacts"));
        assert!(
            required.contains(&"mutation_evidence"),
            "strict schemas require every property"
        );
        assert_eq!(
            schema["properties"]["mutation_evidence"]["items"]["properties"]["applied_evidence"]
                ["description"],
            "The mutated path and the mutated line as that run printed it."
        );
        let task = with_recorded_worktree(submitted_mason_task("passed", full_declaration()));
        assert_eq!(mason_result_for_task(&task, &[]).1, None);
        let value = mason_declaration_value(&mason_delivery_for_task(&task, &[]).unwrap()).unwrap();
        let recorded = wt();
        assert_eq!(value["artifacts"]["worktree_path"], recorded.path.as_str());
        assert_eq!(value["artifacts"]["branch"], recorded.branch.as_str());
        assert_eq!(value["notes"][0], "declared");
    }

    /// An older worker may still declare `artifacts`; it is accepted and ignored on both paths,
    /// and the recorded worktree replaces it.
    #[test]
    fn declared_artifacts_are_accepted_and_ignored_in_favour_of_the_task_record() {
        let mut declared = full_declaration();
        declared["artifacts"] =
            serde_json::json!({"worktree_path": "/elsewhere", "branch": "someone-else"});
        let recorded = wt();
        let submitted = with_recorded_worktree(submitted_mason_task("passed", declared.clone()));
        let text =
            with_recorded_worktree(prefrontal_core::manager::task_record::ManagerTaskRecord {
                agent: Some("mason".into()),
                started_at: Some(1000),
                ..Default::default()
            });
        let messages = vec![msg(
            "assistant",
            &format!("{MASON_RESULT_OPEN}{declared}{MASON_RESULT_CLOSE}"),
        )];
        for (task, messages) in [(&submitted, &[][..]), (&text, &messages[..])] {
            assert!(mason_result_for_task(task, messages).0.is_some());
            let value =
                mason_declaration_value(&mason_delivery_for_task(task, messages).unwrap()).unwrap();
            assert_eq!(value["artifacts"]["worktree_path"], recorded.path.as_str());
            assert_eq!(value["artifacts"]["branch"], recorded.branch.as_str());
        }
        // Without a recorded worktree the declared one is still not believed.
        let mut no_worktree = text.clone();
        no_worktree.worktree_json = None;
        let value =
            mason_declaration_value(&mason_delivery_for_task(&no_worktree, &messages).unwrap())
                .unwrap();
        assert!(value.get("artifacts").is_none(), "{value}");
    }

    /// Record the launch schema used to decide which claims a submission must carry.
    fn with_run_schema(
        mut task: prefrontal_core::manager::task_record::ManagerTaskRecord,
        structured_output: Value,
    ) -> prefrontal_core::manager::task_record::ManagerTaskRecord {
        let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
        state.run_sends.insert(
            "run-mason".into(),
            crate::llm_runner_consumer::RecordedSend {
                send_id: "send-mason".into(),
                request: serde_json::json!({ "structured_output": structured_output }).into(),
                project_root: None,
                scope: None,
            },
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        task
    }

    /// A schema an older core launched workers with: it asked for `artifacts` and none of
    /// the claim fields.
    fn older_launch_schema() -> Value {
        let string = serde_json::json!({"type": "string"});
        let strings = serde_json::json!({"type": "array", "items": string});
        serde_json::json!({"mode": "submit_tool", "name": "mason_result", "schema": {
            "type": "object",
            "properties": {
                "status": {"type": "string", "enum": ["completed", "blocked", "failed"]},
                "changed_files": strings, "commit_sha": string, "verified": strings,
                "artifacts": {"type": "object", "properties": {"worktree_path": string, "branch": string},
                    "required": ["worktree_path", "branch"], "additionalProperties": false},
                "notes": strings,
            },
            "required": ["status", "changed_files", "commit_sha", "verified", "artifacts", "notes"],
            "additionalProperties": false,
        }})
    }

    #[test]
    fn an_older_schema_submission_is_judged_by_the_schema_its_run_was_launched_with() {
        let body = serde_json::json!({"status": "completed", "changed_files": [], "commit_sha": "",
            "verified": ["old worker"], "notes": ["sent under the older schema"],
            "artifacts": {"worktree_path": "/elsewhere", "branch": "someone-else"}});
        // Launched under the older schema: accepted, and the declared artifacts give way to
        // the task's own worktree.
        let old_run = with_recorded_worktree(with_run_schema(
            submitted_mason_task_as_sent("passed", body.clone()),
            older_launch_schema(),
        ));
        let (result, refusal) = mason_result_for_task(&old_run, &[]);
        assert_eq!(refusal, None);
        assert_eq!(result.unwrap().status, "completed");
        let value =
            mason_declaration_value(&mason_delivery_for_task(&old_run, &[]).unwrap()).unwrap();
        assert_eq!(value["artifacts"]["worktree_path"], wt().path.as_str());
        assert_eq!(value["artifacts"]["branch"], wt().branch.as_str());
        // The same body from a run launched with the current schema is refused, naming
        // the claim it skipped.
        let new_run = with_recorded_worktree(with_run_schema(
            submitted_mason_task_as_sent("passed", body),
            MASON_RESULT_CONTRACT.send_member(),
        ));
        let (result, refusal) = mason_result_for_task(&new_run, &[]);
        assert!(result.is_none());
        assert!(
            refusal
                .as_deref()
                .is_some_and(|refusal| refusal.contains("is missing")
                    && ["confidence", "least_confident"]
                        .iter()
                        .any(|field| refusal.contains(field))),
            "{refusal:?}"
        );
        assert!(mason_delivery_for_task(&new_run, &[]).is_none());
    }

    #[test]
    fn both_paths_require_confidence_and_least_confident() {
        for field in ["confidence", "least_confident"] {
            let mut declared = full_declaration();
            declared.as_object_mut().unwrap().remove(field);
            let submitted = submitted_mason_task_as_sent("passed", declared.clone());
            let (result, refusal) = mason_result_for_task(&submitted, &[]);
            assert!(result.is_none(), "{field}");
            assert!(
                refusal.unwrap().contains(&format!("{field} is missing")),
                "{field}"
            );
            assert!(
                !MASON_RESULT_CONTRACT.reply_parses(&declared.to_string()),
                "{field}"
            );
            let messages = vec![msg(
                "assistant",
                &format!("{MASON_RESULT_OPEN}{declared}{MASON_RESULT_CLOSE}"),
            )];
            let (result, refusal) = latest_mason_result_diagnosed_since(&messages, 0);
            assert!(result.is_none(), "{field}");
            assert!(
                refusal.unwrap().contains(&format!("{field} is missing")),
                "{field}"
            );
        }
        let mut rated = full_declaration();
        rated["confidence"] = serde_json::json!(80);
        assert_eq!(
            latest_mason_result(&[msg(
                "assistant",
                &format!("{MASON_RESULT_OPEN}{rated}{MASON_RESULT_CLOSE}")
            )])
            .unwrap()
            .confidence,
            Some(80)
        );
    }

    #[test]
    fn both_paths_accept_omitted_mutation_evidence_even_for_an_older_run_schema() {
        let mut declared = full_declaration();
        declared
            .as_object_mut()
            .unwrap()
            .remove("mutation_evidence");
        let schema = mason_result_schema();
        assert!(schema["properties"].get("mutation_evidence").is_some());

        for recorded_schema in [None, Some(schema.clone()), {
            let mut old = schema;
            old["required"]
                .as_array_mut()
                .unwrap()
                .retain(|field| field != "mutation_evidence");
            Some(old)
        }] {
            let mut submitted = submitted_mason_task_as_sent("passed", declared.clone());
            if let Some(schema) = recorded_schema {
                submitted = with_run_schema(
                    submitted,
                    serde_json::json!({"mode": "submit_tool", "name": "mason_result", "schema": schema}),
                );
            }
            let (result, refusal) = mason_result_for_task(&submitted, &[]);
            assert!(refusal.is_none(), "{refusal:?}");
            assert_eq!(result.unwrap().mutation_evidence, None);
        }
        assert!(MASON_RESULT_CONTRACT.reply_parses(&declared.to_string()));
        let messages = vec![msg(
            "assistant",
            &format!("{MASON_RESULT_OPEN}{declared}{MASON_RESULT_CLOSE}"),
        )];
        let (result, refusal) = latest_mason_result_diagnosed_since(&messages, 0);
        assert!(refusal.is_none(), "{refusal:?}");
        assert_eq!(result.unwrap().mutation_evidence, None);

        declared["mutation_evidence"] = serde_json::json!("not an array");
        assert_eq!(
            decode_worker_declaration(&declared).unwrap_err(),
            "mutation_evidence is not an array"
        );
    }

    #[test]
    fn submitted_mason_declaration_wins_over_conflicting_text() {
        let task = submitted_mason_task(
            "passed",
            serde_json::json!({"mutation_evidence": [], "confidence": null, "least_confident": [], "status": "blocked", "notes": ["tool"]}),
        );
        let messages = vec![msg("assistant", "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"notes\":[\"text\"]}</alfonso_background_result>")];
        assert_eq!(
            mason_result_for_task(&task, &messages).0.unwrap().status,
            "blocked"
        );
        let value =
            mason_declaration_value(&mason_delivery_for_task(&task, &messages).unwrap()).unwrap();
        assert_eq!(value["notes"][0], "tool");
    }

    #[test]
    fn invalid_mason_submission_is_refused_and_reasked_despite_valid_text() {
        let task = submitted_mason_task(
            "failed",
            serde_json::json!({"mutation_evidence": [], "confidence": null, "least_confident": [], "status": "completed"}),
        );
        let messages = vec![msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\"}</alfonso_background_result>",
        )];
        let (result, refusal) = mason_result_for_task(&task, &messages);
        assert!(result.is_none());
        let failure = MasonContractFailure::MissingContract { refusal };
        let nudge = mason_nudge_text_for_task(&task, &failure, None, None);
        assert!(nudge.contains("#/status: must be a string"));
        assert!(nudge.contains("Call submit_result with your final declaration before you stop."));
        assert!(nudge.contains(
            "submit_result refused your declaration: structured output failed validation"
        ));
        assert!(!nudge.contains(MASON_RESULT_OPEN));
        assert!(!nudge.contains("STRUCTURED OUTPUT REJECTED"));
        assert!(mason_delivery_for_task(&task, &messages).is_none());
    }

    #[test]
    fn mason_submission_is_fenced_by_task_window_and_snapshot() {
        let task = submitted_mason_task("passed", serde_json::json!({"status": "completed"}));
        for changed in 0..2 {
            let mut task = task.clone();
            let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
            match changed {
                0 => task.started_at = Some(2000),
                1 => {
                    state
                        .mason_submissions
                        .get_mut("run-mason")
                        .unwrap()
                        .snapshotted_at = 999
                }
                _ => unreachable!(),
            }
            task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
            assert!(mason_result_for_task(&task, &[]).0.is_none());
        }
    }

    #[test]
    fn mason_known_declaration_survives_pending_followup_without_finishing_it() {
        let task = submitted_mason_task("passed", serde_json::json!({"status":"completed"}));
        for hold in 0..4 {
            let mut task = task.clone();
            let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
            match hold {
                0 => state.active_run_id = Some("owner-nudge".into()),
                1 => state.queued_send_ids.push("queued".into()),
                2 => state.queued_submission_ids.push("queued".into()),
                _ => state.pending_answer_ids.push("answer".into()),
            }
            task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
            assert!(
                mason_result_for_task(&task, &[]).0.is_some(),
                "unfinished followup work does not erase a known declaration"
            );
            assert!(!mason_declaration_ready(&task));
            assert!(!mason_submission_finishes_turn(&task));
        }
    }

    #[test]
    fn mason_initial_submission_window_survives_nudge_but_not_revival() {
        let mut task = submitted_mason_task("passed", serde_json::json!({"status":"completed"}));
        task.time_created = 900;
        let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
        state.mason_initial_run_id = Some("run-mason".into());
        state.mason_initial_started_at = Some(1000);
        state.mason_run_anchors.insert("run-mason".into(), 900);
        state
            .mason_submissions
            .get_mut("run-mason")
            .unwrap()
            .started_at = 900;
        state.journal_mason_run_send(
            std::path::Path::new("."),
            "session",
            crate::llm_runner_consumer::RecordedSend {
                send_id: "owner-nudge".into(),
                request: serde_json::json!({"prompt":"status?"}).into(),
                project_root: None,
                scope: None,
            },
            &task,
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(mason_report_captured(&task, &state, "run-mason"));
        assert!(mason_result_for_task(&task, &[]).0.is_some());
        task.started_at = Some(1050);
        assert!(!mason_report_captured(&task, &state, "run-mason"));
        assert!(
            mason_result_for_task(&task, &[]).0.is_none(),
            "a fresh snapshot cannot re-admit an earlier attempt's initial run"
        );
    }

    #[test]
    fn mason_delivery_after_permission_request_uses_both_sources() {
        let task = submitted_mason_task("passed", serde_json::json!({"status":"completed"}));
        assert!(mason_delivery_for_task_since(&task, &[], 1100).is_some());
        assert!(mason_delivery_for_task_since(&task, &[], 1101).is_none());
        let task = submitted_mason_task("absent", Value::Null);
        let messages = vec![msg(
            "assistant",
            "<alfonso_background_result>{\"status\":\"completed\",\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[]}</alfonso_background_result>",
        )];
        assert!(mason_delivery_for_task_since(&task, &messages, 1000).is_some());
        assert!(mason_delivery_for_task_since(&task, &messages, 1001).is_none());
    }

    #[test]
    fn mason_report_anchor_after_task_start_is_in_the_current_window() {
        let mut task = submitted_mason_task(
            "passed",
            serde_json::json!({"mutation_evidence": [], "confidence": null, "least_confident": [], "status":"completed"}),
        );
        let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
        state.mason_run_anchors.insert("run-mason".into(), 1100);
        state
            .mason_submissions
            .get_mut("run-mason")
            .unwrap()
            .started_at = 1100;
        state
            .mason_submissions
            .get_mut("run-mason")
            .unwrap()
            .snapshotted_at = 1200;
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(mason_run_in_task_window(&task, &state, "run-mason", 1100));
        assert!(mason_result_for_task(&task, &[]).0.is_some());
        assert!(!mason_reports_pending(&task));
    }

    #[test]
    fn readable_failed_submission_keeps_submit_repair_after_an_older_report_timeout() {
        let mut task = submitted_mason_task(
            "failed",
            serde_json::json!({"mutation_evidence": [], "confidence": null, "least_confident": [], "status":"completed"}),
        );
        let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
        state.mason_report_retries.insert(
            "older-unread-run".into(),
            MasonReportRetry {
                started_at: 1000,
                failures: 5,
                fallback_at: Some(2000),
                ..Default::default()
            },
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(mason_report_fallback(&task));
        assert!(!mason_legacy_result_required(&task));
        assert!(!mason_reports_pending(&task));
        let (result, refusal) = mason_result_for_task(&task, &[]);
        assert!(result.is_none());
        let failure = MasonContractFailure::MissingContract { refusal };
        let nudge = mason_nudge_text_for_task(&task, &failure, None, None);
        assert!(nudge.contains(
            "submit_result refused your declaration: structured output failed validation"
        ));
        assert!(!nudge.contains(MASON_RESULT_OPEN));
        assert!(!nudge.contains("no longer offered"));
    }

    #[test]
    fn mason_submit_nudge_has_only_submit_instructions_for_missing_and_worktree_refusals() {
        let task = submitted_mason_task("absent", Value::Null);
        let failure = MasonContractFailure::MissingContract { refusal: None };
        let missing = mason_nudge_text_for_task(&task, &failure, Some(&wt()), None);
        assert!(missing.contains("you did not call submit_result in this run"));
        assert_eq!(
            mason_failure_reason_for_task(&task, &failure),
            "missing_contract: you did not call submit_result in this run"
        );
        assert!(missing.contains("If your parent told you to hold"));
        // Core reads the worktree path and branch from its own record, so no nudge asks for them.
        assert!(!missing.contains("worktree_path must be"));
        assert!(!missing.contains(MASON_RESULT_OPEN));
        for failure in [
            MasonContractFailure::MissingCommitSha {
                changed_files: vec!["src/lib.rs".into()],
            },
            MasonContractFailure::WorktreeDirty {
                dirty_status: " M src/lib.rs".into(),
            },
        ] {
            let nudge = mason_nudge_text_for_task(&task, &failure, None, None);
            assert!(nudge.contains(&failure.reason()));
            assert!(
                nudge.contains("Call submit_result with your final declaration before you stop.")
            );
            assert!(!nudge.contains(MASON_RESULT_OPEN));
        }
    }

    #[test]
    fn mason_recovery_fallback_nudge_has_only_the_text_contract() {
        let mut task = submitted_mason_task("absent", Value::Null);
        let mut state = crate::work_run_state::parse_llm_runner_run_state(&task);
        state.mason_report_retries.insert(
            "run-mason".into(),
            MasonReportRetry {
                started_at: 1000,
                fallback_at: Some(2000),
                ..Default::default()
            },
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        let nudge = mason_nudge_text_for_task(
            &task,
            &MasonContractFailure::MissingContract { refusal: None },
            None,
            None,
        );
        assert!(nudge.contains("Why it was refused: core could not read back the declaration you submitted, and submit_result is no longer offered in this session."));
        assert!(nudge.contains(MASON_RESULT_OPEN));
        assert!(nudge.contains(MASON_RESULT_CLOSE));
        assert!(!nudge.contains("Call submit_result"));
        assert!(!nudge.contains("LEGACY DECLARATION FALLBACK"));
        assert_eq!(
            mason_failure_reason_for_task(
                &task,
                &MasonContractFailure::MissingContract { refusal: None }
            ),
            MasonContractFailure::MissingContract { refusal: None }.reason()
        );
    }

    #[test]
    fn mason_text_fallback_is_accepted_when_submission_is_absent() {
        let mut task = submitted_mason_task("absent", Value::Null);
        let messages = vec![msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\"}</alfonso_background_result>",
        )];
        for substrate in ["broca", "opencode", "pi"] {
            task.substrate = Some(substrate.into());
            assert_eq!(
                mason_result_for_task(&task, &messages).0.unwrap().status,
                "completed"
            );
            let delivery = mason_delivery_for_task(&task, &messages).unwrap();
            assert_eq!(
                mason_declaration_value(&delivery).unwrap()["declaration_source"],
                "text"
            );
        }
    }

    #[test]
    fn declared_uncommitted_nudge_lists_source_paths_without_porcelain_status() {
        assert_eq!(
            declared_uncommitted_nudge(" M src/main.rs\n?? \"new file.rs\"\n?? .cortexkit/internal-docs/notes.md").unwrap(),
            "You reported done, but src/main.rs, new file.rs still have uncommitted changes, and a delivery needs a commit. Commit them, then submit your report again."
        );
        assert_eq!(
            declared_uncommitted_nudge("R  old.rs -> new.rs\n M new.rs").unwrap(),
            "You reported done, but old.rs, new.rs still have uncommitted changes, and a delivery needs a commit. Commit them, then submit your report again."
        );
        assert_eq!(
            declared_uncommitted_nudge(" M README.md").unwrap(),
            "You reported done, but README.md still has uncommitted changes, and a delivery needs a commit. Commit it, then submit your report again."
        );
        assert!(declared_uncommitted_nudge("?? .cortexkit/internal-docs/notes.md").is_none());
        assert!(declared_uncommitted_nudge("").is_none());
    }

    #[test]
    fn declared_uncommitted_nudge_caps_the_path_list_at_ten() {
        let paths = (1..=12).map(|n| format!("file{n}.rs")).collect::<Vec<_>>();
        for count in [10, 12] {
            let dirty = paths[..count]
                .iter()
                .map(|path| format!("?? {path}"))
                .collect::<Vec<_>>()
                .join("\n");
            let suffix = if count == 10 { "" } else { ", and 2 more" };
            assert_eq!(
                declared_uncommitted_nudge(&dirty).unwrap(),
                format!("You reported done, but file1.rs, file2.rs, file3.rs, file4.rs, file5.rs, file6.rs, file7.rs, file8.rs, file9.rs, file10.rs{suffix} still have uncommitted changes, and a delivery needs a commit. Commit them, then submit your report again.")
            );
        }
    }

    fn wt() -> TaskWorktree {
        TaskWorktree {
            path: "/wt/task".into(),
            branch: "alfonso/task/bg_x".into(),
            base_sha: "base123".into(),
            repo_root: "/repo".into(),
            hydrated_paths: vec![],
            hydration_errors: vec![],
            launch_hydration_omissions: Vec::new(),
            hydration_pending: false,
            pending_create: false,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries: Vec::new(),
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: None,
        }
    }

    fn obs(dirty: Option<&str>, head: Option<&str>, missing: bool) -> WorktreeObservation {
        WorktreeObservation {
            dirty_status: dirty.map(str::to_string),
            head_sha: head.map(str::to_string),
            tracked_tree_paths: Some(Vec::new()),
            directory_missing: missing,
        }
    }

    #[test]
    fn mason_contract_full_matrix() {
        let completed = |files: &[&str], sha: Option<&str>| MasonResult {
            status: "completed".into(),
            changed_files: files.iter().map(|s| s.to_string()).collect(),
            commit_sha: sha.map(str::to_string),
            mutation_evidence: None,
            confidence: None,
            least_confident: None,
            repair: None,
        };
        // No block → missing_contract.
        assert!(matches!(
            check_mason_contract(None, Some(&wt()), || obs(Some(""), Some("h"), false)),
            Err(MasonContractFailure::MissingContract { refusal: None })
        ));
        // blocked/failed are legitimate stops.
        let blocked = MasonResult {
            status: "blocked".into(),
            changed_files: vec![],
            commit_sha: None,
            mutation_evidence: None,
            confidence: None,
            least_confident: None,
            repair: None,
        };
        assert!(
            check_mason_contract(Some(&blocked), Some(&wt()), || obs(None, None, false)).is_ok()
        );
        // No worktree → block alone satisfies.
        assert!(check_mason_contract(Some(&completed(&[], None)), None, || unreachable!()).is_ok());
        // Declared path still dirty → worktree_dirty.
        assert!(matches!(
            check_mason_contract(
                Some(&completed(&["a.rs"], Some("h2"))),
                Some(&wt()),
                || obs(Some(" M a.rs"), Some("h2"), false)
            ),
            Err(MasonContractFailure::WorktreeDirty { .. })
        ));
        // Unrelated dirty paths do not refuse a declared+committed report.
        assert_eq!(
            check_mason_contract(
                Some(&completed(&["a.rs"], Some("h2"))),
                Some(&wt()),
                || obs(
                    Some(" M ARCHITECTURE.md\n?? STRUCTURE.md"),
                    Some("h2"),
                    false
                )
            ),
            Ok(MasonContractOk {
                stray_dirty_paths: vec!["ARCHITECTURE.md".into(), "STRUCTURE.md".into()],
            })
        );
        // Unreadable status on a PRESENT directory → uninspectable.
        assert!(matches!(
            check_mason_contract(Some(&completed(&[], None)), Some(&wt()), || obs(
                None,
                Some("h"),
                false
            )),
            Err(MasonContractFailure::WorktreeUninspectable {
                operation: "status"
            })
        ));
        // RECLAIMED directory (missing) → clean by construction; HEAD from the branch ref.
        assert!(check_mason_contract(
            Some(&completed(&["a.rs"], Some("h2"))),
            Some(&wt()),
            || obs(None, Some("h2"), true)
        )
        .is_ok());
        // HEAD == base with declared changes → no_commit_for_declared_changes.
        assert!(matches!(
            check_mason_contract(Some(&completed(&["a.rs"], None)), Some(&wt()), || obs(
                Some(""),
                Some("base123"),
                false
            )),
            Err(MasonContractFailure::NoCommitForDeclaredChanges { .. })
        ));
        // HEAD == base, no changes → satisfied.
        assert!(
            check_mason_contract(Some(&completed(&[], None)), Some(&wt()), || obs(
                Some(""),
                Some("base123"),
                false
            ))
            .is_ok()
        );
        // HEAD != base, no commit_sha → missing_commit_sha.
        assert!(matches!(
            check_mason_contract(Some(&completed(&["a.rs"], None)), Some(&wt()), || obs(
                Some(""),
                Some("h2"),
                false
            )),
            Err(MasonContractFailure::MissingCommitSha { .. })
        ));
        // Mismatched sha.
        assert!(matches!(
            check_mason_contract(
                Some(&completed(&["a.rs"], Some("other"))),
                Some(&wt()),
                || obs(Some(""), Some("h2"), false)
            ),
            Err(MasonContractFailure::CommitShaMismatch { .. })
        ));
        // An empty tree diff is a committed provenance-only delivery, not missing source files.
        assert!(
            check_mason_contract(Some(&completed(&[], Some("h2"))), Some(&wt()), || obs(
                Some(""),
                Some("h2"),
                false
            ))
            .is_ok()
        );
        let missing_paths =
            check_mason_contract(Some(&completed(&[], Some("h2"))), Some(&wt()), || {
                WorktreeObservation {
                    dirty_status: Some(String::new()),
                    head_sha: Some("h2".into()),
                    tracked_tree_paths: Some(vec!["src/real.rs".into()]),
                    directory_missing: false,
                }
            })
            .unwrap_err();
        assert!(matches!(
            &missing_paths,
            MasonContractFailure::CommittedChangesMissingChangedFiles { changed_paths, .. }
                if changed_paths == &["src/real.rs"]
        ));
        assert!(missing_paths.reason().contains("src/real.rs"));
        assert!(mason_nudge_text(&missing_paths, Some(&wt())).contains("src/real.rs"));
        assert_eq!(
            empty_commit_sha_decision(true, false, false),
            EmptyCommitShaDecision::CommitlessReport
        );
        assert_eq!(
            empty_commit_sha_decision(false, true, false),
            EmptyCommitShaDecision::CommitlessReport
        );
        assert_eq!(
            empty_commit_sha_decision(false, false, false),
            EmptyCommitShaDecision::DeclaredUncommitted
        );
        let annotated = inject_delivery_arm(
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[],\"commit_sha\":\"\"}</alfonso_background_result>",
            COMMITLESS_REPORT,
            COMMITLESS_REPORT,
        );
        assert!(annotated.contains("commitless_report"));
        // Fully satisfied.
        assert_eq!(
            check_mason_contract(
                Some(&completed(&["a.rs"], Some("h2"))),
                Some(&wt()),
                || obs(Some(""), Some("h2"), false)
            ),
            Ok(MasonContractOk::default())
        );
    }

    #[test]
    fn carried_artifact_dirt_accepts_commitless_declaration_mutation_proof() {
        let changed_files = vec![
            format!(
                "{}/designs/scratch-volumes.md",
                crate::internal_docs::CARRIED_ROOTS[0]
            ),
            format!(
                "{}/scratch-volumes.sh",
                crate::internal_docs::CARRIED_ROOTS[1]
            ),
        ];
        let carried_status = format!("?? {}\n?? {}", changed_files[0], changed_files[1]);
        let carried_only = carried_artifact_changes_are_commitless(&changed_files, &carried_status);
        assert!(
            carried_only,
            "removing the carried-root exception must fail this commitless declaration"
        );
        assert_eq!(
            empty_commit_sha_decision(false, false, carried_only),
            EmptyCommitShaDecision::CommitlessReport,
            "settlement carries these artifacts, so they must not need a Git commit"
        );

        let nudge = mason_nudge_text(
            &MasonContractFailure::MissingContract { refusal: None },
            Some(&wt()),
        );
        assert!(nudge.contains("Leave files under"), "{nudge}");
        assert!(nudge.contains("uncommitted"), "{nudge}");
        assert!(nudge.contains("commitless report"), "{nudge}");
        assert!(
            nudge.contains(crate::internal_docs::CARRIED_ROOTS[0]),
            "{nudge}"
        );
        assert!(
            nudge.contains(crate::internal_docs::CARRIED_ROOTS[1]),
            "{nudge}"
        );
        let dirty_nudge = mason_nudge_text(
            &MasonContractFailure::WorktreeDirty {
                dirty_status: carried_status.clone(),
            },
            Some(&wt()),
        );
        assert!(
            dirty_nudge.contains("only uncommitted paths are in settlement-carried artifact roots"),
            "{dirty_nudge}"
        );
        assert!(
            dirty_nudge.contains("completed commitless report"),
            "{dirty_nudge}"
        );
        assert!(
            !dirty_nudge.contains("create one or more commits"),
            "{dirty_nudge}"
        );
    }

    #[test]
    fn carried_artifacts_with_tracked_dirt_still_require_a_commit() {
        let changed_files = vec![format!(
            "{}/designs/scratch-volumes.md",
            crate::internal_docs::CARRIED_ROOTS[0]
        )];
        let dirty_status = format!("?? {}\n M src/lib.rs", changed_files[0]);
        let carried_only = carried_artifact_changes_are_commitless(&changed_files, &dirty_status);
        assert!(!carried_only, "tracked source dirt must not be waived");
        assert_eq!(
            empty_commit_sha_decision(false, false, carried_only),
            EmptyCommitShaDecision::DeclaredUncommitted
        );
        let nudge = mason_nudge_text(
            &MasonContractFailure::WorktreeDirty {
                dirty_status: dirty_status.clone(),
            },
            Some(&wt()),
        );
        assert!(
            nudge.contains("Commit tracked source and other uncarried changes"),
            "{nudge}"
        );
    }

    #[test]
    fn mason_contract_refuses_uncommitted_declared_path_both_directions_mutation_proof() {
        let completed = |files: &[&str], sha: Option<&str>| MasonResult {
            status: "completed".into(),
            changed_files: files.iter().map(|s| s.to_string()).collect(),
            commit_sha: sha.map(str::to_string),
            mutation_evidence: None,
            confidence: None,
            least_confident: None,
            repair: None,
        };
        let declared_dirty = check_mason_contract(
            Some(&completed(&["src/lib.rs"], Some("h2"))),
            Some(&wt()),
            || obs(Some(" M src/lib.rs\n M ARCHITECTURE.md"), Some("h2"), false),
        );
        assert!(
            matches!(
                declared_dirty,
                Err(MasonContractFailure::WorktreeDirty { dirty_status })
                    if dirty_status == " M src/lib.rs"
            ),
            "a declared path that is still uncommitted must refuse; restoring whole-tree dirty would still fail this case but dropping declared-set matching reddens the filtered status"
        );
        assert_eq!(
            check_mason_contract(
                Some(&completed(&["src/lib.rs"], Some("h2"))),
                Some(&wt()),
                || obs(Some(" M ARCHITECTURE.md"), Some("h2"), false),
            ),
            Ok(MasonContractOk {
                stray_dirty_paths: vec!["ARCHITECTURE.md".into()],
            }),
            "restoring the whole-tree dirty check reddens this harvest of a committed declared set"
        );
        assert!(
            matches!(
                check_mason_contract(
                    Some(&completed(&["src/lib.rs"], Some("h2"))),
                    Some(&wt()),
                    || obs(Some("M src/lib.rs"), Some("h2"), false),
                ),
                Err(MasonContractFailure::WorktreeDirty { .. })
            ),
            "trimmed porcelain from git() must still treat an unstaged declared path as uncommitted"
        );
    }

    #[test]
    fn inject_stray_dirty_paths_rewrites_the_result_block() {
        let original = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"a.rs\"]}</alfonso_background_result>";
        let rewritten = inject_stray_dirty_paths(original, &["ARCHITECTURE.md".into()]);
        assert!(rewritten.contains("\"stray_dirty_paths\":[\"ARCHITECTURE.md\"]"));
        assert_eq!(inject_stray_dirty_paths(original, &[]), original);
    }

    const DECLARATION: &str = "{\"status\":\"completed\",\"changed_files\":[\"docs/gates.md\",\"scripts/probe.ts\"],\"commit_sha\":\"abc1234\",\"verified\":[],\"notes\":[],\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[]}";

    /// The refusal the gate would attach to a missing-contract failure, and the nudge the worker
    /// would read, for a single assistant reply.
    fn refusal_and_nudge(text: &str) -> (Option<MasonResult>, Option<String>, String) {
        let (parsed, refusal) = latest_mason_result_diagnosed_since(&[msg("assistant", text)], 0);
        let nudge = mason_nudge_text(
            &MasonContractFailure::MissingContract {
                refusal: refusal.clone(),
            },
            None,
        );
        (parsed, refusal, nudge)
    }

    #[test]
    fn an_unterminated_block_that_is_exactly_one_declaration_is_accepted_and_marked_repaired() {
        let text = format!("Done.\n{MASON_RESULT_OPEN}\n{DECLARATION}\n");
        let messages = [msg("assistant", &text)];
        let parsed = latest_mason_result_since(&messages, 0).expect("repaired declaration");
        assert_eq!(parsed.status, "completed");
        assert_eq!(parsed.commit_sha.as_deref(), Some("abc1234"));
        assert_eq!(parsed.repair, Some(RESULT_REPAIR_MISSING_CLOSE_TAG));

        let block = latest_mason_result_block_since(&messages, 0).expect("stored block");
        assert!(block.starts_with(MASON_RESULT_OPEN) && block.ends_with(MASON_RESULT_CLOSE));
        assert!(block.contains("\"result_repair\":\"missing_close_tag\""));
        // The stored result replaces the unterminated original with the closed, marked block,
        // so every later reader of the stored text finds exactly one parseable block.
        let stored = splice_result_block(&text, &block);
        assert_eq!(stored, format!("Done.\n{block}"));
        assert_eq!(
            latest_mason_result_since(&[msg("assistant", &stored)], 0)
                .expect("stored block reparses")
                .repair,
            None,
            "the stored block is closed, so rereading it needs no repair"
        );

        // A well-formed block is untouched by the repair path.
        let closed = format!("{MASON_RESULT_OPEN}{DECLARATION}{MASON_RESULT_CLOSE}");
        assert_eq!(
            latest_mason_result_since(&[msg("assistant", &closed)], 0)
                .unwrap()
                .repair,
            None
        );
        assert_eq!(splice_result_block(&closed, &closed), closed);
    }

    #[test]
    fn an_unterminated_block_with_trailing_text_is_refused_with_the_missing_close_tag_reason() {
        let (parsed, refusal, nudge) = refusal_and_nudge(&format!(
            "{MASON_RESULT_OPEN}\n{DECLARATION}\nThanks for reviewing."
        ));
        assert!(parsed.is_none(), "trailing prose must not be repaired");
        let refusal = refusal.expect("refusal reason");
        assert!(
            refusal.contains(&format!("no closing {MASON_RESULT_CLOSE} tag")),
            "{refusal}"
        );
        assert!(
            refusal.contains("trailing characters at line 2 column 1"),
            "{refusal}"
        );
        assert!(
            nudge.contains(&refusal),
            "the worker must read the reason: {nudge}"
        );

        // A second object after the first is refused the same way.
        let (parsed, refusal, _) =
            refusal_and_nudge(&format!("{MASON_RESULT_OPEN}{DECLARATION}{DECLARATION}"));
        assert!(parsed.is_none());
        assert!(refusal.unwrap().contains("trailing characters"));
    }

    #[test]
    fn invalid_json_and_bad_status_are_refused_with_their_specific_reasons() {
        let (parsed, refusal, nudge) = refusal_and_nudge(&format!(
            "{MASON_RESULT_OPEN}{{\"status\":\"completed\",}}{MASON_RESULT_CLOSE}"
        ));
        assert!(parsed.is_none());
        let refusal = refusal.expect("serde reason");
        assert!(
            refusal.contains("does not parse") && refusal.contains("line 1 column 23"),
            "{refusal}"
        );
        assert!(nudge.contains(&refusal), "{nudge}");

        let (_, refusal, nudge) = refusal_and_nudge(&format!(
            "{MASON_RESULT_OPEN}{{\"status\":\"done\"}}{MASON_RESULT_CLOSE}"
        ));
        let refusal = refusal.expect("status reason");
        assert!(
            refusal.contains("status \"done\" is not one of"),
            "{refusal}"
        );
        assert!(nudge.contains(&refusal), "{nudge}");

        // An unterminated block holding valid JSON with a bad status names both problems.
        let (parsed, refusal, _) =
            refusal_and_nudge(&format!("{MASON_RESULT_OPEN}{{\"status\":\"done\"}}"));
        assert!(parsed.is_none());
        let refusal = refusal.unwrap();
        assert!(
            refusal.contains("no closing") && refusal.contains("\"done\""),
            "{refusal}"
        );

        // No block at all still says so instead of a bare reminder.
        let (_, refusal, nudge) = refusal_and_nudge("All done, see the commit.");
        assert_eq!(refusal, None);
        assert!(
            nudge.contains("no <alfonso_background_result> block was found"),
            "{nudge}"
        );

        // A readable declaration earlier in the run wins; the later malformed block is not
        // reported as the refusal.
        let (parsed, refusal) = latest_mason_result_diagnosed_since(
            &[
                msg(
                    "assistant",
                    &format!("{MASON_RESULT_OPEN}{DECLARATION}{MASON_RESULT_CLOSE}"),
                ),
                msg(
                    "assistant",
                    &format!("{MASON_RESULT_OPEN}not json{MASON_RESULT_CLOSE}"),
                ),
            ],
            0,
        );
        assert!(parsed.is_some());
        assert_eq!(refusal, None);
    }

    /// The wrapper a refused worker is told to send must carry the literal `<` tag: a worker
    /// that copies a sanitized `\u{2039}` tag from its instructions can never be accepted.
    fn assert_nudge_teaches_the_literal_tag(nudge: &str) {
        assert!(
            nudge.contains(&format!(
                "Use exactly this wrapper:\n{MASON_RESULT_OPEN}\n{{\"status\""
            )),
            "{nudge}"
        );
        assert!(nudge.contains(MASON_RESULT_CLOSE), "{nudge}");
    }

    #[test]
    fn look_alike_brackets_are_refused_with_the_bracket_that_was_used() {
        let cases = [
            (
                format!("\u{2039}{MASON_RESULT_NAME}\u{203A}\n{DECLARATION}\n\u{2039}/{MASON_RESULT_NAME}\u{203A}"),
                "found \u{2039}alfonso_background_result\u{203A}, which uses a U+2039 bracket in place of <",
            ),
            (
                format!("\u{2039}{MASON_RESULT_NAME}>\n{DECLARATION}\n\u{2039}/{MASON_RESULT_NAME}>"),
                "found \u{2039}alfonso_background_result>, which uses a U+2039 bracket in place of <",
            ),
            (
                format!("&lt;{MASON_RESULT_NAME}&gt;\n{DECLARATION}\n&lt;/{MASON_RESULT_NAME}&gt;"),
                "found &lt;alfonso_background_result&gt;, which uses an HTML-escaped &lt; in place of <",
            ),
            (
                format!("\\u003c{MASON_RESULT_NAME}\\u003e\n{DECLARATION}"),
                "found \\u003calfonso_background_result\\u003e, which uses a JSON-escaped \\u003c in place of <",
            ),
        ];
        for (text, expected) in cases {
            let (parsed, refusal, nudge) = refusal_and_nudge(&text);
            assert!(
                parsed.is_none(),
                "a look-alike tag must not be accepted: {text}"
            );
            let refusal = refusal.expect("a named refusal, not 'no block found'");
            assert!(refusal.contains(expected), "{refusal}");
            assert!(
                refusal.contains("send it with plain < and >, as <alfonso_background_result>"),
                "{refusal}"
            );
            assert!(nudge.contains(&refusal), "{nudge}");
            assert_nudge_teaches_the_literal_tag(&nudge);
        }

        // A real opening tag closed with a look-alike names the closing tag.
        let (parsed, refusal, _) = refusal_and_nudge(&format!(
            "{MASON_RESULT_OPEN}\n{DECLARATION}\n\u{2039}/{MASON_RESULT_NAME}>"
        ));
        assert!(parsed.is_none());
        let refusal = refusal.unwrap();
        assert!(
            refusal.contains("the block is closed with \u{2039}/alfonso_background_result>, which uses a U+2039 bracket")
                && refusal.contains("close it with plain </alfonso_background_result>"),
            "{refusal}"
        );

        // The real tag still wins over a look-alike mention elsewhere in the same reply.
        let (parsed, refusal, _) = refusal_and_nudge(&format!(
            "Not \u{2039}{MASON_RESULT_NAME}> but:\n{MASON_RESULT_OPEN}{DECLARATION}{MASON_RESULT_CLOSE}"
        ));
        assert!(parsed.is_some());
        assert_eq!(refusal, None);
    }

    #[test]
    fn a_valid_declaration_inside_a_code_fence_is_accepted() {
        // Models often fence their declaration. A fenced block that reads as a declaration has
        // always been accepted, and naming the fence must not turn it into a refusal.
        for fence in ["```", "```json", "~~~"] {
            let close = &fence[..3];
            let text = format!(
                "Done.\n{fence}\n{MASON_RESULT_OPEN}\n{DECLARATION}\n{MASON_RESULT_CLOSE}\n{close}\n"
            );
            let (parsed, refusal, _) = refusal_and_nudge(&text);
            assert_eq!(
                parsed.expect("fenced declaration").commit_sha.as_deref(),
                Some("abc1234"),
                "{text}"
            );
            assert_eq!(refusal, None);
            assert!(latest_mason_result_block_since(&[msg("assistant", &text)], 0).is_some());
            assert!(mason_declaration_value(&text).is_some());
        }
        // An unclosed fence (the block runs to the end of the reply) is accepted as well.
        let (parsed, _, _) = refusal_and_nudge(&format!(
            "```\n{MASON_RESULT_OPEN}{DECLARATION}{MASON_RESULT_CLOSE}"
        ));
        assert!(parsed.is_some());
    }

    #[test]
    fn a_refused_block_inside_a_code_fence_names_the_fence_in_its_refusal() {
        for fence in ["```", "~~~"] {
            let text = format!(
                "Done.\n{fence}\n{MASON_RESULT_OPEN}\n{{\"status\":\"done\"}}\n{MASON_RESULT_CLOSE}\n{fence}\n"
            );
            let (parsed, refusal, nudge) = refusal_and_nudge(&text);
            assert!(parsed.is_none(), "{text}");
            let refusal = refusal.expect("refusal");
            assert!(
                refusal.starts_with("status \"done\" is not one of")
                    && refusal.ends_with("; the block was also inside a code fence; send the corrected block unfenced, with the <alfonso_background_result> line outside any ``` or ~~~ fence"),
                "{refusal}"
            );
            assert!(nudge.contains(&refusal), "{nudge}");
        }

        // An unfenced refusal does not mention a fence.
        let (_, refusal, _) = refusal_and_nudge(&format!(
            "{MASON_RESULT_OPEN}{{\"status\":\"done\"}}{MASON_RESULT_CLOSE}"
        ));
        assert!(!refusal.unwrap().contains("code fence"));

        // A fenced refused block followed by a readable one: the readable block is accepted and
        // no refusal (fence or otherwise) is reported.
        let text = format!(
            "Log:\n```\n{MASON_RESULT_OPEN}{{\"status\":\"done\"}}{MASON_RESULT_CLOSE}\n```\n{MASON_RESULT_OPEN}\n{DECLARATION}\n{MASON_RESULT_CLOSE}"
        );
        let (parsed, refusal, _) = refusal_and_nudge(&text);
        assert_eq!(
            parsed.expect("readable block").commit_sha.as_deref(),
            Some("abc1234")
        );
        assert_eq!(refusal, None);
    }

    #[test]
    fn a_provider_envelope_reply_is_refused_as_a_runner_capture_defect() {
        let block = format!("{MASON_RESULT_OPEN}\n{DECLARATION}\n{MASON_RESULT_CLOSE}");
        let envelope = serde_json::json!({
            "provider_state": {"format": "open_ai_responses_chatgpt"},
            "text": block,
        })
        .to_string();
        // serde_json leaves `<` unescaped, so the raw tag is visible in the envelope text; a
        // serializer that writes \u003c hides it, and both must name the envelope.
        let escaped = envelope.replace('<', "\\u003c");
        for text in [envelope, escaped] {
            let (parsed, refusal, nudge) = refusal_and_nudge(&text);
            assert!(parsed.is_none(), "{text}");
            let refusal = refusal.expect("envelope refusal");
            assert!(
                refusal.starts_with("the reply is a provider envelope (JSON) holding the block in its text field; this is a runner capture defect"),
                "{refusal}"
            );
            assert!(nudge.contains(&refusal), "{nudge}");
        }
    }

    #[test]
    fn a_block_only_in_reasoning_is_refused_as_not_reply_text() {
        let mut message = msg("assistant", "Finished.");
        message.parts.insert(
            0,
            CanonicalPart::Reasoning {
                text: format!("{MASON_RESULT_OPEN}{DECLARATION}{MASON_RESULT_CLOSE}"),
            },
        );
        let (parsed, refusal) = latest_mason_result_diagnosed_since(&[message], 0);
        assert!(parsed.is_none());
        assert!(refusal
            .unwrap()
            .starts_with("the block appeared only in your reasoning, not in your reply text"));
    }

    #[test]
    fn every_contract_nudge_names_the_tag_with_a_literal_angle_bracket() {
        let failures = [
            MasonContractFailure::MissingContract { refusal: None },
            MasonContractFailure::MissingContract {
                refusal: Some("status is missing".into()),
            },
            MasonContractFailure::WorktreeUninspectable {
                operation: "status",
            },
            MasonContractFailure::WorktreeDirty {
                dirty_status: " M a.rs".into(),
            },
            MasonContractFailure::NoCommitForDeclaredChanges {
                changed_files: vec!["a.rs".into()],
            },
            MasonContractFailure::MissingCommitSha {
                changed_files: vec![],
            },
            MasonContractFailure::CommitShaMismatch {
                expected_head_sha: "h1".into(),
                reported_commit_sha: "h2".into(),
            },
        ];
        for failure in failures {
            let nudge = mason_nudge_text(&failure, Some(&wt()));
            assert!(nudge.contains("<alfonso_background_result>"), "{nudge}");
            assert!(!nudge.contains('\u{2039}'), "{nudge}");
        }
        let missing = mason_nudge_text(
            &MasonContractFailure::MissingContract { refusal: None },
            None,
        );
        assert_nudge_teaches_the_literal_tag(&missing);
    }
    #[test]
    fn the_exhausted_ladder_records_the_last_refusal_on_the_task() {
        let failure = MasonContractFailure::MissingContract {
            refusal: Some("the block has no closing tag".into()),
        };
        assert_eq!(
            contract_exhausted_error(Some(&failure.reason())),
            "finished without meeting its finalization contract after repeated nudges; last refusal: missing_contract: the block has no closing tag"
        );
        assert_eq!(
            contract_exhausted_error(None),
            "finished without meeting its finalization contract after repeated nudges"
        );
        assert_eq!(
            MasonContractFailure::CommitShaMismatch {
                expected_head_sha: "h2".into(),
                reported_commit_sha: "h1".into(),
            }
            .reason(),
            "commit_sha_mismatch: commit_sha h1 does not match HEAD h2"
        );
    }

    #[test]
    fn mason_result_parses_the_last_block_from_assistant_text_only() {
        let messages = vec![
            msg("user", "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"failed\"}</alfonso_background_result>"),
            msg("assistant", "first try <alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"blocked\",\"changed_files\":[]}</alfonso_background_result>"),
            msg("assistant", "final <alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"a.rs\",\"\"],\"commit_sha\":\" abc \"}</alfonso_background_result>"),
        ];
        let parsed = latest_mason_result(&messages).unwrap();
        assert_eq!(parsed.status, "completed");
        assert_eq!(parsed.changed_files, vec!["a.rs"]);
        assert_eq!(parsed.commit_sha.as_deref(), Some("abc"));
        let block = latest_mason_result_block(&messages).unwrap();
        assert!(block.contains("\"status\":\"completed\""));
        assert!(!block.contains("first try"));
        let same_message = msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"blocked\"}</alfonso_background_result> then <alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"commit_sha\":\"last\"}</alfonso_background_result>",
        );
        assert!(latest_mason_result_block(&[same_message])
            .unwrap()
            .contains("\"commit_sha\":\"last\""));
        // Malformed JSON / bad status inside tags → ignored (no panic, no result).
        assert!(latest_mason_result(&[msg(
            "assistant",
            "<alfonso_background_result>not json</alfonso_background_result>"
        )])
        .is_none());
        assert!(latest_mason_result(&[msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"maybe\"}</alfonso_background_result>"
        )])
        .is_none());
    }

    #[test]
    fn delivery_declaration_orders_same_millisecond_bursts() {
        use prefrontal_core::manager::canonical::MessageOrder;
        for last in [10, 100] {
            let messages: Vec<_> = ((last - 2)..=last).rev().map(|ordinal| {
                let mut message = msg("assistant", &format!("<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"commit_sha\":\"sha-{ordinal}\"}}</alfonso_background_result>"));
                message.created_at = 1_000;
                message.seq = Some(MessageOrder::Ordinal(ordinal));
                message
            }).collect();
            assert_eq!(
                latest_mason_result(&messages).unwrap().commit_sha,
                Some(format!("sha-{last}"))
            );
        }
    }

    #[test]
    fn optional_mutation_evidence_is_preserved_in_the_delivery_block() {
        let reported = msg(
            "assistant",
            "<alfonso_background_result>{\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"mutation_evidence\":[{\"control\":\"neutralize guard\",\"expected_red\":\"guard_test\",\"captured_output\":\"test guard_test ... FAILED\",\"applied_evidence\":\"git diff --stat non-empty against index; empty after restore against index\",\"outcome\":\"reddened\"}]}</alfonso_background_result>",
        );
        let parsed =
            latest_mason_result(std::slice::from_ref(&reported)).expect("result with evidence");
        assert_eq!(
            parsed.mutation_evidence,
            Some(vec![MutationEvidence {
                control: "neutralize guard".into(),
                expected_red: "guard_test".into(),
                captured_output: "test guard_test ... FAILED".into(),
                applied_evidence: Some(
                    "git diff --stat non-empty against index; empty after restore against index"
                        .into()
                ),
                outcome: Some(MutationEvidenceOutcome::Reddened),
                proof_id: None,
                obligation_id: None,
            }])
        );
        assert!(latest_mason_result_block(&[reported])
            .expect("delivery block")
            .contains("\"mutation_evidence\""));

        // Workers may omit proofs or explicitly report an empty list.
        let none = msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[]}</alfonso_background_result>",
        );
        assert_eq!(
            latest_mason_result(&[none])
                .expect("result")
                .mutation_evidence,
            Some(vec![])
        );
        let legacy = msg(
            "assistant",
            "<alfonso_background_result>{\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[]}</alfonso_background_result>",
        );
        let (result, refusal) = latest_mason_result_diagnosed_since(&[legacy], 0);
        assert_eq!(
            result.expect("result without evidence").mutation_evidence,
            None
        );
        assert!(refusal.is_none(), "{refusal:?}");
    }

    #[test]
    fn confidence_and_least_confident_round_trip_and_are_required() {
        let reported = msg(
            "assistant",
            "<alfonso_background_result>{\"status\":\"completed\",\"mutation_evidence\":[],\"confidence\":83,\"least_confident\":[{\"path\":\"src/review.rs\",\"hunk_or_symbol\":\"parse_diff\",\"why\":\"rename syntax\"}]}</alfonso_background_result>",
        );
        let parsed = latest_mason_result(&[reported]).expect("self-report fields");
        assert_eq!(parsed.confidence, Some(83));
        assert_eq!(
            parsed.least_confident,
            Some(vec![LeastConfident {
                path: "src/review.rs".into(),
                hunk_or_symbol: "parse_diff".into(),
                why: "rename syntax".into(),
            }])
        );

        // A null confidence and an empty list are the declared "no such claim".
        let unstated = msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\"}</alfonso_background_result>",
        );
        let unstated = latest_mason_result(&[unstated]).expect("result");
        assert_eq!(unstated.confidence, None);
        assert_eq!(unstated.least_confident, Some(vec![]));
        // The legacy shape without either field is refused by name.
        let legacy = msg(
            "assistant",
            "<alfonso_background_result>{\"mutation_evidence\":[],\"status\":\"completed\"}</alfonso_background_result>",
        );
        let (result, refusal) = latest_mason_result_diagnosed_since(&[legacy], 0);
        assert!(result.is_none());
        assert!(refusal.unwrap().contains("least_confident is missing"));
    }

    #[test]
    fn legacy_proof_artifact_does_not_affect_decoded_mutation_evidence() {
        let payload = serde_json::json!({"status":"completed","confidence":null,"least_confident":[],"mutation_evidence":[
            {"proof_id":"guard","captured_output":"test failed","proof_artifact":"legacy field"}
        ]});
        let legacy_schema = serde_json::json!({"properties":{"mutation_evidence":{"items":{
            "properties":{"proof_artifact":{"type":"string"}}, "required":["proof_artifact"]
        }}}});
        let entries = decode_submitted_declaration(&payload, Some(&legacy_schema))
            .unwrap()
            .mutation_evidence
            .unwrap();
        assert_eq!(entries[0].proof_id.as_deref(), Some("guard"));
        assert_eq!(entries[0].captured_output, "test failed");
    }

    #[test]
    fn contract_agent_classes() {
        assert_eq!(contract_agent(Some("mason")), Some(ContractAgent::Mason));
        assert_eq!(
            contract_agent(Some("alfonso-junior")),
            Some(ContractAgent::Mason)
        );
        assert_eq!(contract_agent(Some("council-member")), None);
        assert_eq!(contract_agent(Some("explore")), None);
        assert_eq!(contract_agent(None), None);
    }
}
