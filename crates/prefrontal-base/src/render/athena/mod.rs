//! Athena consult and spec status rendering.

use serde::Deserialize;
use serde_json::{json, Map, Value};

pub const OP_RENDER_VIEW: &str = "athena.render_view";
pub const OP_CANCEL_VIEW: &str = "athena.cancel_view";

/// How many `evidence.include` files the detail view lists by path. Beyond
/// this the consult view writes the full manifest to a file and the line
/// naming the hidden count carries its path.
pub const EVIDENCE_INCLUDES_LISTED: usize = 20;

/// Lead-in of the line shown when a spec campaign's stored folded document cannot
/// be read: in the consult detail view, and in spec reports and replies that would
/// otherwise read the document as having no sections. The parser's error follows it.
pub const SPEC_DOCUMENT_UNREADABLE_LINE: &str =
    "Spec document unreadable, so its sections and mint policy are unknown:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AthenaRenderError {
    pub code: &'static str,
    pub message: String,
}

impl AthenaRenderError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

pub fn dispatch(method: &str, input: &Value) -> Result<Value, AthenaRenderError> {
    if method != OP_RENDER_VIEW {
        return Err(AthenaRenderError {
            code: "unknown_method",
            message: format!("unknown method '{method}'"),
        });
    }
    Ok(json!({ "rendered_text": render_view(input)? }))
}

pub fn render_view(input: &Value) -> Result<String, AthenaRenderError> {
    let operation = string_field(input, "operation")
        .ok_or_else(|| AthenaRenderError::invalid("athena.render_view requires operation"))?;
    let reply = input.get("reply").unwrap_or(&Value::Null);
    match operation {
        "list" => Ok(render_consult_list(reply, required_now_ms(input)?)),
        "detail" => Ok(render_consult_detail(reply, required_now_ms(input)?)),
        "spec_status" => Ok(render_spec_status(reply, required_now_ms(input)?)),
        "cancel" => Ok(render_cancel_outcome(
            string_field_any(input, &["consult_id", "consultId"])
                .ok_or_else(|| AthenaRenderError::invalid("cancel view requires consult_id"))?,
            reply,
        )),
        "not_found" => Ok(render_not_found(
            string_field_any(input, &["consult_id", "consultId"]).unwrap_or("unknown"),
        )),
        other => Err(AthenaRenderError::invalid(format!(
            "athena.render_view operation '{other}' is unknown"
        ))),
    }
}

fn required_now_ms(input: &Value) -> Result<f64, AthenaRenderError> {
    number_value(input.get("now_ms").or_else(|| input.get("nowMs")))
        .ok_or_else(|| AthenaRenderError::invalid("athena.render_view requires finite now_ms"))
}

fn object(value: Option<&Value>) -> Option<&Map<String, Value>> {
    value.and_then(Value::as_object)
}

fn records(value: Option<&Value>) -> Vec<&Map<String, Value>> {
    value
        .and_then(Value::as_array)
        .map(|rows| rows.iter().filter_map(Value::as_object).collect())
        .unwrap_or_default()
}

fn string_field<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn string_field_any<'a>(value: &'a Value, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| string_field(value, name))
}

fn map_string<'a>(value: &'a Map<String, Value>, name: &str) -> Option<&'a str> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn number_value(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
}

fn number_display(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

fn string_values(value: Option<&Value>) -> Vec<&str> {
    value
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .filter(|value| !value.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn format_compact_duration(total_seconds: f64) -> String {
    let seconds = total_seconds.floor().max(0.0) as i64;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 24 {
        let remainder_minutes = minutes % 60;
        return if remainder_minutes > 0 {
            format!("{hours}h {remainder_minutes}m")
        } else {
            format!("{hours}h")
        };
    }
    let days = hours / 24;
    let remainder_hours = hours % 24;
    if remainder_hours > 0 {
        format!("{days}d {remainder_hours}h")
    } else {
        format!("{days}d")
    }
}

fn age_from(started_at_ms: Option<&Value>, now_ms: f64) -> String {
    number_value(started_at_ms)
        .map(|started| format_compact_duration((now_ms - started) / 1_000.0))
        .unwrap_or_else(|| "unknown".to_string())
}

fn infer_kind(row: &Map<String, Value>) -> &str {
    if let Some(kind) = map_string(row, "kind") {
        return kind;
    }
    if row.get("validationOnly").and_then(Value::as_bool) == Some(true)
        || row.contains_key("slices")
        || row.contains_key("epic")
    {
        return "spec";
    }
    "verdict"
}

/// Whether a consult row has finished: its phase is terminal (`done`, `failed` or
/// `superseded`, the consult phases the store treats as terminal) and it is not
/// parked. A cancelled or rejected consult ends in `failed` with that reason.
fn consult_row_finished(row: &Map<String, Value>) -> bool {
    map_string(row, "holdingPhase").is_none()
        && matches!(
            map_string(row, "phase"),
            Some("done" | "failed" | "superseded")
        )
}

fn format_consult_state(row: &Map<String, Value>) -> String {
    // A campaign parked at an owner escalation keeps engine phase `fanout`, so
    // "running (fanout)" would read as a round in flight for as long as it sits
    // parked. Its holding phase leads instead, worded as the detail view's phase.
    if let Some(holding) = map_string(row, "holdingPhase") {
        let round = number_value(row.get("holdingRound"))
            .filter(|round| *round >= 0.0)
            .map(|round| format!(" (round {})", number_display(round)))
            .unwrap_or_default();
        return format!("parked: {holding}{round}, waiting for refire");
    }
    let phase = map_string(row, "phase").unwrap_or("unknown");
    if !consult_row_finished(row) {
        return format!("running ({phase})");
    }
    map_string(row, "terminalReason")
        .map(|reason| format!("{phase} ({reason})"))
        .unwrap_or_else(|| phase.to_string())
}

fn format_counts(row: &Map<String, Value>) -> Option<String> {
    let mut counts = Vec::new();
    if let Some(count) = number_value(row.get("verdictCount")) {
        counts.push(format!("verdicts={}", number_display(count)));
    }
    if let Some(count) = number_value(row.get("evidenceCount")) {
        counts.push(format!("evidence={}", number_display(count)));
    }
    (!counts.is_empty()).then(|| counts.join(" "))
}

fn panel_seating_summary(value: Option<&Value>) -> Option<&str> {
    object(value).and_then(|row| map_string(row, "summary"))
}

fn rejection_summary(row: &Map<String, Value>) -> Option<String> {
    if let Some(reason) = map_string(row, "failureReason") {
        return Some(reason.to_string());
    }
    let failures = records(row.get("slices"))
        .into_iter()
        .filter_map(|slice| {
            let dispatch = object(slice.get("dispatch"))?;
            let reason = map_string(dispatch, "failureReason")?;
            let label = map_string(slice, "title")
                .or_else(|| map_string(slice, "id"))
                .unwrap_or("slice");
            Some(format!("{label}: {reason}"))
        })
        .collect::<Vec<_>>();
    (!failures.is_empty()).then(|| failures.join("; "))
}

fn validation_marker(row: &Map<String, Value>) -> Option<&'static str> {
    (row.get("validationOnly").and_then(Value::as_bool) == Some(true))
        .then_some("validation (no build)")
}

fn format_consult_block(row: &Map<String, Value>, now_ms: f64) -> String {
    let mut lines = vec![
        format!(
            "consult: {}",
            map_string(row, "consultId").unwrap_or("unknown")
        ),
        format!("kind: {}", infer_kind(row)),
        format!("state: {}", format_consult_state(row)),
        format!("age: {}", age_from(row.get("startedAtMs"), now_ms)),
        format!(
            "caller: {}",
            map_string(row, "callerSession")
                .or_else(|| map_string(row, "callerSessionId"))
                .unwrap_or("unknown")
        ),
    ];
    if let Some(marker) = validation_marker(row) {
        lines.push(marker.to_string());
    }
    if let Some(rejection) = rejection_summary(row) {
        lines.push(format!("rejection: {rejection}"));
    }
    if let Some(text) =
        object(row.get("panelSeating")).and_then(|panel| map_string(panel, "shortfallText"))
    {
        lines.push(format!("panel: {text}"));
    } else if let Some(panel) = panel_seating_summary(row.get("panelSeating")) {
        lines.push(format!("panel: {panel}"));
    }
    if let Some(counts) = format_counts(row) {
        lines.push(format!("counts: {counts}"));
    }
    let engine_phase = map_string(row, "enginePhase");
    let engine_round = number_value(row.get("engineRound"));
    let shown_phase = map_string(row, "holdingPhase").or_else(|| map_string(row, "phase"));
    if let Some(engine_phase) = engine_phase.filter(|phase| Some(*phase) != shown_phase) {
        let round = engine_round
            .filter(|round| *round >= 0.0)
            .map(|round| format!(" (round {})", number_display(round)))
            .unwrap_or_default();
        lines.push(format!("engine state: {engine_phase}{round}"));
    }
    // A holding reason already named by the state line is not repeated.
    if let Some(reason) = map_string(row, "holdingReason")
        .filter(|reason| Some(*reason) != map_string(row, "holdingPhase"))
    {
        lines.push(format!("holding reason: {reason}"));
    }
    if let Some(ask_id) = map_string(row, "pendingAskId") {
        lines.push(format!("pending ask: {ask_id}"));
    }
    // An owner's own park answer is what the parked campaign waits for.
    if let Some(wait) = map_string(row, "waitsFor") {
        lines.push(wait.to_string());
    }
    if let Some(path) = map_string(row, "outputPath") {
        lines.push(format!("output: {path}"));
    }
    lines.join("\n")
}

/// How many finished consults the default list shows; the runtime fetches the
/// same number.
pub const LIST_FINISHED_SHOWN: usize = 5;
/// The longest rejection reason a list line carries; the detail view has it whole.
const LIST_REASON_MAX_CHARS: usize = 160;

/// A rejection reason as one line of at most [`LIST_REASON_MAX_CHARS`]
/// characters: line breaks and runs of spaces fold to one space so a reason
/// never spreads a list entry over several lines.
fn list_reason(reason: &str) -> String {
    let folded = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    if folded.chars().count() <= LIST_REASON_MAX_CHARS {
        return folded;
    }
    let mut cut = folded
        .chars()
        .take(LIST_REASON_MAX_CHARS)
        .collect::<String>();
    cut.push('…');
    cut
}

/// One consult as a single list line: id, kind, state and age, then a finished
/// consult's rejection reason, its output path, and the ask an open one waits on.
fn format_consult_line(row: &Map<String, Value>, now_ms: f64) -> String {
    let finished = consult_row_finished(row);
    let mut line = format!(
        "{} · {} · {} · {}",
        map_string(row, "consultId").unwrap_or("unknown"),
        infer_kind(row),
        format_consult_state(row),
        age_from(row.get("startedAtMs"), now_ms)
    );
    if finished {
        if let Some(reason) = rejection_summary(row) {
            line.push_str(" · ");
            line.push_str(&list_reason(&reason));
        }
    }
    if let Some(path) = map_string(row, "outputPath") {
        line.push_str(&format!(" · output: {path}"));
    }
    if !finished {
        if let Some(ask_id) = map_string(row, "pendingAskId") {
            line.push_str(&format!(" · waiting on {ask_id}"));
        }
    }
    line
}

/// The Athena list: every open consult, then the newest finished
/// ones, one line each. The reply's `consults` are newest first; `finishedTotal`
/// counts every finished consult, including those the reply leaves out.
fn render_consult_list(reply: &Value, now_ms: f64) -> String {
    let reply = object(Some(reply));
    let consults = records(reply.and_then(|value| value.get("consults")));
    let (finished, open): (Vec<_>, Vec<_>) = consults
        .into_iter()
        .partition(|row| consult_row_finished(row));
    let shown = finished
        .iter()
        .take(LIST_FINISHED_SHOWN)
        .copied()
        .collect::<Vec<_>>();
    let finished_total = reply
        .and_then(|value| value.get("finishedTotal"))
        .and_then(Value::as_u64)
        .map(|total| total as usize)
        .unwrap_or(finished.len())
        .max(finished.len());
    let mut lines = Vec::new();
    if open.is_empty() {
        lines.push("Open: none".to_string());
    } else {
        lines.push(format!("Open ({}):", open.len()));
        lines.extend(open.iter().map(|row| format_consult_line(row, now_ms)));
    }
    if shown.is_empty() {
        lines.push("Recent finished: none".to_string());
    } else {
        lines.push(format!(
            "Recent finished ({} of {finished_total}):",
            shown.len()
        ));
        lines.extend(shown.iter().map(|row| format_consult_line(row, now_ms)));
    }
    if !open.is_empty() || !shown.is_empty() {
        lines.push(
            "Open one for its panel, seats and full reason: athena(action=\"show\", consult_id=\"ct_...\")."
                .to_string(),
        );
    }
    lines.join("\n")
}

fn plan_summary(value: Option<&Value>, panel_seating: Option<&Value>) -> Option<String> {
    let plan = object(value)?;
    let mut parts = Vec::new();
    if let Some(class) = map_string(plan, "class") {
        parts.push(format!("class={class}"));
    }
    if let Some(mode) = map_string(plan, "executionMode") {
        parts.push(format!("mode={mode}"));
    }
    if let Some(mode) = map_string(plan, "evidenceMode") {
        parts.push(format!("evidence={mode}"));
    }
    if let Some(gather) = plan.get("gather").and_then(Value::as_bool) {
        parts.push(format!("gather={}", if gather { "yes" } else { "no" }));
    }
    if let Some(panel) = object(plan.get("panelSpec")) {
        let mut panel_parts = Vec::new();
        if let Some(size) = number_value(panel.get("size")) {
            panel_parts.push(number_display(size));
        }
        if let Some(class) = map_string(panel, "class") {
            panel_parts.push(class.to_string());
        }
        if let Some(floor) = number_value(panel.get("iqFloor")) {
            panel_parts.push(format!("iq>={}", number_display(floor)));
        }
        if let Some(diversity) = map_string(panel, "diversity") {
            panel_parts.push(diversity.to_string());
        }
        if let Some(seating) = panel_seating_summary(panel_seating) {
            parts.push(seating.to_string());
        } else if !panel_parts.is_empty() {
            parts.push(format!("panel={}", panel_parts.join(",")));
        }
    }
    let clamps = string_values(plan.get("clamps"));
    if !clamps.is_empty() {
        parts.push(format!("clamps={}", clamps.join(",")));
    }
    Some(if parts.is_empty() {
        "present".to_string()
    } else {
        parts.join("; ")
    })
}

fn route_key(attempt: &Map<String, Value>) -> String {
    if let Some(model) = object(attempt.get("model")) {
        let provider = map_string(model, "providerID").or_else(|| map_string(model, "provider"));
        let model_id = map_string(model, "modelID").or_else(|| map_string(model, "model"));
        if let (Some(provider), Some(model_id)) = (provider, model_id) {
            return format!("{provider}/{model_id}");
        }
    }
    map_string(attempt, "subjectKey")
        .map(|subject| {
            let bytes = subject.as_bytes();
            if subject.starts_with("slot") {
                if let Some(colon) = bytes.iter().position(|byte| *byte == b':') {
                    if bytes[4..colon].iter().all(u8::is_ascii_digit) {
                        return subject[colon + 1..].to_string();
                    }
                }
            }
            subject.to_string()
        })
        .filter(|subject| !subject.is_empty())
        .unwrap_or_else(|| "unknown".to_string())
}

fn format_attempt(attempt: &Map<String, Value>, now_ms: f64) -> String {
    // A named leg (the spec ruling application pass) replaces the phase it runs
    // in, so the pass never reads as a fanout member.
    let phase = map_string(attempt, "leg")
        .or_else(|| map_string(attempt, "phase"))
        .unwrap_or("unknown");
    let phase_label = number_value(attempt.get("round"))
        .filter(|round| *round >= 0.0)
        .map(|round| format!("{phase}/r{}", number_display(round)))
        .unwrap_or_else(|| phase.to_string());
    format!(
        "{} | {} | {} | {}{}",
        route_key(attempt),
        phase_label,
        if map_string(attempt, "sendOutcome") == Some("unknown") {
            "TODO-TEXT(the review seat ended without confirmation whether its request was sent)"
        } else {
            map_string(attempt, "state").unwrap_or("unknown")
        },
        age_from(attempt.get("startedAtMs"), now_ms),
        map_string(attempt, "routingWait")
            .map(|wait| format!(" | {wait}"))
            .unwrap_or_default()
    )
}

#[cfg(test)]
mod routing_wait_render_tests {
    use super::*;

    #[test]
    fn athena_and_work_attempts_show_refusal_and_retry_time() {
        let wait = "waiting for account_selection_refused until 2026-10-21T05:00:00.000Z";
        let attempt =
            serde_json::json!({"phase":"synthesize", "state":"prepared", "routingWait":wait});
        assert!(format_attempt(attempt.as_object().unwrap(), 0.0).contains(wait));
        let open = render_open_spec_attempts(&serde_json::json!([attempt]), 0.0);
        assert!(
            open.contains(wait),
            "work show must retain the wait: {open}"
        );
    }
}

fn format_evidence(value: Option<&Value>) -> String {
    let Some(evidence) = object(value) else {
        return "0".to_string();
    };
    let count = number_value(evidence.get("count")).unwrap_or(0.0);
    let mut kinds = object(evidence.get("unitKinds"))
        .map(|unit_kinds| {
            unit_kinds
                .iter()
                .filter_map(|(kind, value)| {
                    number_value(Some(value))
                        .map(|count| format!("{kind}={}", number_display(count)))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    kinds.sort();
    if kinds.is_empty() {
        number_display(count)
    } else {
        format!("{} ({})", number_display(count), kinds.join(", "))
    }
}

/// One prompt-mentioned file and how it reached the panel: `whole`, `symbols`
/// (with the symbols sent), `pointer` (left for the gatherer to read), or
/// `deferred` (placed once the seated panel's ceiling is known), or
/// `not_in_repository` (reads like a path but names no file at the pinned
/// commit, so nothing was sent for it).
fn format_named_path(named: &Map<String, Value>) -> String {
    let path = map_string(named, "path").unwrap_or("unknown");
    let mode = map_string(named, "mode").unwrap_or("unknown");
    let mut rendered = if mode == "not_in_repository" {
        format!("- {path}: mentioned, not in the repository")
    } else if matches!(
        mode,
        "mentioned, not attached" | "attached foreign" | "skipped (binary)" | "skipped (symlink)"
    ) {
        format!("- {path}: {mode}")
    } else {
        let bytes = number_value(named.get("bytes")).unwrap_or(0.0);
        let tokens = number_value(named.get("tokens")).unwrap_or(0.0);
        let mut rendered = format!(
            "- {path}: {mode} ({} bytes, ~{} tokens",
            number_display(bytes),
            number_display(tokens)
        );
        if let Some(share) = number_value(named.get("shareTokens")) {
            rendered.push_str(&format!("; share {} tokens", number_display(share)));
        }
        rendered.push(')');
        rendered
    };
    let symbols = named
        .get("symbols")
        .and_then(Value::as_array)
        .map(|symbols| symbols.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    if !symbols.is_empty() {
        rendered.push_str(&format!(" symbols: {}", symbols.join(", ")));
    }
    let notes = named
        .get("notes")
        .and_then(Value::as_array)
        .map(|notes| notes.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    if !notes.is_empty() {
        rendered.push_str(&format!(" ({})", notes.join("; ")));
    }
    rendered
}

fn format_verdict(verdict: &Map<String, Value>) -> String {
    let status = map_string(verdict, "verdictStatus").unwrap_or("recorded");
    let status = if status == "partial" {
        "partial: stopped before submitting"
    } else {
        status
    };
    let mut rendered = format!(
        "{} | {}",
        map_string(verdict, "memberKey").unwrap_or("unknown"),
        status
    );
    if let Some(round) = number_value(verdict.get("round")) {
        rendered.push_str(&format!(" | r{}", number_display(round)));
    }
    rendered
}

fn format_spec_status_block(row: &Map<String, Value>, now_ms: f64) -> String {
    let mut lines = format_consult_block(row, now_ms)
        .split('\n')
        .map(str::to_string)
        .collect::<Vec<_>>();
    if let Some(holding) = map_string(row, "holding") {
        lines.push(holding.to_string());
    }
    for slice in records(row.get("slices")) {
        let id = map_string(slice, "id").unwrap_or("unknown");
        let title = map_string(slice, "title").unwrap_or("untitled");
        let status = map_string(slice, "status").unwrap_or("unknown");
        lines.push(format!("slice: {id} · {title} · {status}"));
        let Some(dispatch) = object(slice.get("dispatch")) else {
            lines.push("dispatch: none".to_string());
            continue;
        };
        let task_state = map_string(dispatch, "taskState").unwrap_or("unknown");
        let task_id = map_string(dispatch, "backgroundTaskId")
            .map(|id| format!(" · {id}"))
            .unwrap_or_default();
        let reason = map_string(dispatch, "failureReason")
            .map(|reason| format!(" · rejection={reason}"))
            .unwrap_or_default();
        lines.push(format!("dispatch: {task_state}{task_id}{reason}"));
    }
    lines.join("\n")
}

fn render_spec_status(reply: &Value, now_ms: f64) -> String {
    let consults = records(object(Some(reply)).and_then(|value| value.get("consults")));
    let header = format!(
        "Athena spec status: {} shown (newest first)",
        consults.len()
    );
    if consults.is_empty() {
        return format!("{header}\nnone");
    }
    std::iter::once(header)
        .chain(
            consults
                .iter()
                .map(|consult| format_spec_status_block(consult, now_ms)),
        )
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The raw include count is recorded at fire time, before directories expand.
/// Historical fires cannot recover that count from their frozen file list.
pub fn add_include_counts(prompt_json: &str, includes: &mut Value) {
    let prompt: Value = serde_json::from_str(prompt_json).unwrap_or(Value::Null);
    includes["includeEntries"] = prompt
        .get("evidenceIncludeEntries")
        .cloned()
        .unwrap_or(Value::Null);
    includes["includedFiles"] = json!(includes
        .get("paths")
        .and_then(Value::as_array)
        .map_or(0, Vec::len));
}

fn render_evidence_includes(value: &Map<String, Value>, lines: &mut Vec<String>) {
    if let Some(included) = object(value.get("evidenceIncludes")) {
        let paths = included
            .get("paths")
            .and_then(Value::as_array)
            .map(|paths| paths.iter().filter_map(Value::as_str).collect::<Vec<_>>())
            .unwrap_or_default();
        let total_bytes = number_display(number_value(included.get("totalBytes")).unwrap_or(0.0));
        let mut line = match map_string(included, "source") {
            Some(source) if paths.is_empty() => format!("evidence.include: none, from {source}"),
            Some(source) => format!(
                "evidence.include: {} files from {source}, {total_bytes} bytes frozen",
                paths.len()
            ),
            None => format!(
                "evidence.include: {} files, {total_bytes} bytes frozen",
                paths.len()
            ),
        };
        if included.contains_key("includeEntries") {
            let entries = number_value(included.get("includeEntries"))
                .map(number_display)
                .unwrap_or_else(|| "unknown".into());
            let files = number_value(included.get("includedFiles"))
                .map(number_display)
                .unwrap_or_else(|| paths.len().to_string());
            line.push_str(&format!(
                "; includeEntries {entries}, includedFiles {files}"
            ));
        }
        lines.push(line);
        lines.extend(
            paths
                .iter()
                .take(EVIDENCE_INCLUDES_LISTED)
                .map(|path| format!("- {path}")),
        );
        if paths.len() > EVIDENCE_INCLUDES_LISTED {
            let hidden = paths.len() - EVIDENCE_INCLUDES_LISTED;
            lines.push(match map_string(included, "manifestPath") {
                Some(manifest) => format!("- … and {hidden} more; full manifest: {manifest}"),
                None => format!("- … and {hidden} more"),
            });
        }
    }
}

fn render_spec_findings(value: &Map<String, Value>, lines: &mut Vec<String>) {
    let finding_counts = records(value.get("specFindingCounts"));
    if !finding_counts.is_empty() {
        lines.push("spec finding counts:".to_string());
        for row in finding_counts {
            let counts = object(row.get("counts"));
            let axes = [
                "substance_theater",
                "doneness",
                "scope_honesty",
                "coherence",
                "downstream_usability",
            ]
            .iter()
            .filter_map(|axis| {
                counts
                    .and_then(|counts| number_value(counts.get(*axis)))
                    .map(|count| format!("{axis}={}", number_display(count)))
            })
            .collect::<Vec<_>>();
            let round = number_value(row.get("round"))
                .map(number_display)
                .unwrap_or_else(|| "?".into());
            lines.push(format!(
                "round {round}: {}",
                if axes.is_empty() {
                    "none".into()
                } else {
                    axes.join(" ")
                }
            ));
        }
    }
}

/// Shared spec detail below the work header and in the Athena detail view.
pub fn render_spec_detail(reply: &Value) -> String {
    let Some(value) = reply.as_object() else {
        return String::new();
    };
    let mut lines = Vec::new();
    render_spec_findings(value, &mut lines);
    render_evidence_includes(value, &mut lines);
    let open_questions = records(value.get("pendingAsks"));
    let listed = |ask: &Map<String, Value>| {
        open_questions
            .iter()
            .any(|question| question.get("requestID") == ask.get("requestID"))
    };
    if let Some(ask) = object(value.get("pendingAsk")).filter(|ask| !listed(ask)) {
        render_pending_decision_section(&mut lines, ask, value);
    }
    for ask in &open_questions {
        render_pending_decision_section(&mut lines, ask, value);
    }
    if let Some(path) = map_string(value, "outputPath") {
        lines.push(format!("output: {path}"));
    }
    lines.join("\n")
}

/// Name each open generation, rather than inferring activity from slices or phase.
pub fn render_open_spec_attempts(attempts: &Value, now_ms: f64) -> String {
    let attempts = records(Some(attempts));
    if attempts.is_empty() {
        return String::new();
    }
    let mut lines = vec![format!("in-flight attempts: {}", attempts.len())];
    lines.extend(attempts.iter().map(|attempt| {
        format!(
            "{} | {} | {} | age {} (phase {}){}",
            map_string(attempt, "attemptId").unwrap_or("?"),
            map_string(attempt, "role").unwrap_or("?"),
            map_string(attempt, "state").unwrap_or("?"),
            age_from(attempt.get("startedAtMs"), now_ms),
            map_string(attempt, "phase").unwrap_or("?"),
            map_string(attempt, "routingWait")
                .map(|wait| format!(" | {wait}"))
                .unwrap_or_default(),
        )
    }));
    lines.join("\n")
}

fn render_consult_detail(reply: &Value, now_ms: f64) -> String {
    let empty = Map::new();
    let value = reply.as_object().unwrap_or(&empty);
    let current_phase = object(value.get("currentPhase"));
    let phase = current_phase
        .and_then(|current| map_string(current, "phase"))
        .or_else(|| map_string(value, "phase"))
        .unwrap_or("unknown");
    let round = current_phase
        .and_then(|current| number_value(current.get("round")))
        .or_else(|| number_value(value.get("round")));
    let round_text = round
        .filter(|round| *round >= 0.0)
        .map(|round| format!(" (round {})", number_display(round)))
        .unwrap_or_default();
    let partition_parent = map_string(value, "role") == Some("partition_parent");
    let children = records(value.get("partitionChildren"));
    let phase_text = if partition_parent && phase == "await_children" {
        let pending = children
            .iter()
            .filter(|child| !matches!(map_string(child, "phase"), Some("done" | "failed")))
            .collect::<Vec<_>>();
        let states = pending
            .iter()
            .map(|child| {
                let partition = number_value(child.get("partitionId"))
                    .map(number_display)
                    .unwrap_or_else(|| "?".to_string());
                let round = number_value(child.get("round"))
                    .filter(|round| *round >= 0.0)
                    .map(|round| format!(" round {}", number_display(round)))
                    .unwrap_or_default();
                format!("p{partition}{round}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{phase}{round_text} — waiting for {} of {} partitions ({states})",
            pending.len(),
            children.len()
        )
    } else if partition_parent && phase == "synthesize" {
        format!("{phase}{round_text} — aggregating completed partitions")
    } else {
        format!("{phase}{round_text}")
    };
    let mut lines = vec![
        format!(
            "Athena consult: {}",
            map_string(value, "consultId").unwrap_or("unknown")
        ),
        format!("kind: {}", infer_kind(value)),
        format!("phase: {phase_text}"),
        format!("age: {}", age_from(value.get("startedAtMs"), now_ms)),
        format!(
            "caller: {}",
            map_string(value, "callerSession")
                .or_else(|| map_string(value, "callerSessionId"))
                .unwrap_or("unknown")
        ),
    ];
    let readiness_wait = value
        .get("routingWait")
        .and_then(|wait| crate::routing_wait::RoutingWait::deserialize(wait).ok())
        .filter(crate::routing_wait::RoutingWait::is_selection_readiness_wait);
    if let Some(message) = map_string(value, "routingWaitMessage") {
        lines.push(message.to_owned());
    } else if let Some(wait) = readiness_wait {
        lines.push(format!("waiting: {}", wait.message()));
    } else if let Some(wait) = object(value.get("routingWait")) {
        let hold = object(wait.get("pinned_route"));
        let route = hold
            .and_then(|hold| map_string(hold, "route"))
            .unwrap_or("unknown");
        let reason = map_string(wait, "reason").unwrap_or("unknown");
        let retry = wait
            .get("retry_at")
            .and_then(Value::as_i64)
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| "unknown".to_string());
        let notified = hold
            .and_then(|hold| hold.get("owner_notified"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        lines.push(format!(
            "waiting: pinned model {route} refused by routing ({reason}); core asks again at {retry}; caller told: {}",
            if notified { "yes" } else { "not yet" }
        ));
    }
    let engine_phase = current_phase
        .and_then(|current| map_string(current, "enginePhase"))
        .or_else(|| map_string(value, "enginePhase"));
    let engine_round = current_phase
        .and_then(|current| number_value(current.get("engineRound")))
        .or_else(|| number_value(value.get("engineRound")));
    if let Some(engine_phase) = engine_phase.filter(|engine| *engine != phase) {
        let round = engine_round
            .filter(|round| *round >= 0.0)
            .map(|round| format!(" (round {})", number_display(round)))
            .unwrap_or_default();
        lines.push(format!("engine state: {engine_phase}{round}"));
    }
    if let Some(marker) = validation_marker(value) {
        lines.push(marker.to_string());
    }
    if let Some(rejection) = rejection_summary(value) {
        lines.push(format!("rejection: {rejection}"));
    }
    if let Some(reason) = map_string(value, "terminalReason") {
        lines.push(format!("terminal reason: {reason}"));
    }
    if let Some(reason) = map_string(value, "lastRefusalReason") {
        lines.push(format!("last refusal: {reason}"));
    }
    if value.get("requestedPlanIsDefault").and_then(Value::as_bool) == Some(true) {
        lines.push("requested plan: default (pre-classify)".to_string());
    } else if let Some(requested) = plan_summary(value.get("requestedPlan"), None) {
        lines.push(format!("requested plan: {requested}"));
    }
    let panel_seating = object(value.get("panelSeating"));
    let shortfall_text = panel_seating.and_then(|panel| map_string(panel, "shortfallText"));
    let panel_summary = shortfall_text
        .is_none()
        .then_some(value.get("panelSeating"))
        .flatten();
    if let Some(executed) = plan_summary(value.get("executedPlan"), panel_summary) {
        lines.push(format!("executed plan: {executed}"));
    }
    if let Some(text) = shortfall_text {
        lines.push(format!("panel: {text}"));
    }
    if let Some(scope) = map_string(value, "partitionScope") {
        lines.push(format!("partition: {scope}"));
    }
    let attempts = records(value.get("attempts"));
    lines.push(format!("attempts: {}", attempts.len()));
    if !attempts.is_empty() {
        lines.push("route | phase | state | age".to_string());
        lines.extend(
            attempts
                .iter()
                .map(|attempt| format_attempt(attempt, now_ms)),
        );
    }
    lines.push(format!(
        "evidence: {}",
        format_evidence(value.get("evidence"))
    ));
    // Which evidence the review is based on: gathered, or (when every gather
    // attempt failed and the consult fell back) the included files alone.
    if let Some(text) =
        object(value.get("gatherProvenance")).and_then(|provenance| map_string(provenance, "text"))
    {
        lines.push(text.to_string());
    }
    if let Some(mint) = map_string(value, "mintInForce") {
        lines.push(mint.to_string());
    }
    if let Some(pin) = object(value.get("evidenceRef")) {
        lines.push(format!(
            "evidence ref: {} @ {}",
            map_string(pin, "ref").unwrap_or("?"),
            map_string(pin, "headSha").unwrap_or("?")
        ));
    }
    render_evidence_includes(value, &mut lines);
    for repository in records(value.get("foreignEvidence")) {
        lines.push(format!(
            "foreign evidence: {} at {}",
            map_string(repository, "repository").unwrap_or("?"),
            map_string(repository, "headSha").unwrap_or("?")
        ));
        for file in records(repository.get("files")) {
            lines.push(format!(
                "- {} ({} frozen; {})",
                map_string(file, "path").unwrap_or("?"),
                match map_string(file, "freeze") {
                    Some("commit") => "HEAD commit",
                    Some("bytes") => "working-tree bytes",
                    Some(other) => other,
                    None => "?",
                },
                map_string(file, "frozenPath").unwrap_or("?")
            ));
        }
    }
    let named_paths = records(value.get("namedPaths"));
    if !named_paths.is_empty() {
        lines.push("files named in the prompt:".to_string());
        lines.extend(named_paths.iter().map(|named| format_named_path(named)));
    }
    if partition_parent {
        lines.push(format!("partitions: {}", children.len()));
        let plan = object(value.get("partitionPlan"));
        let fences = records(plan.and_then(|plan| plan.get("partitions")));
        for child in &children {
            let partition = number_value(child.get("partitionId"))
                .map(number_display)
                .unwrap_or_else(|| "?".to_string());
            let child_phase = map_string(child, "phase").unwrap_or("unknown");
            let child_round = number_value(child.get("round"))
                .filter(|round| *round >= 0.0)
                .map(|round| format!(" round {}", number_display(round)))
                .unwrap_or_default();
            let verdicts = number_value(child.get("verdictCount"))
                .map(number_display)
                .unwrap_or_else(|| "?".to_string());
            let reason = map_string(child, "terminalReason")
                .map(|reason| format!("; terminal reason: {reason}"))
                .unwrap_or_default();
            let fence = fences
                .iter()
                .find(|fence| fence.get("partitionId") == child.get("partitionId"));
            let paths = fence
                .map(|fence| string_values(fence.get("fileFence")))
                .unwrap_or_default();
            let preview = paths.iter().take(3).copied().collect::<Vec<_>>().join(", ");
            let more = if paths.len() > 3 { ", ..." } else { "" };
            lines.push(format!("p{partition}: {} | {child_phase}{child_round} | {verdicts} verdicts | updated {} ago{reason} | fence: {} files ({preview}{more})",
                map_string(child, "consultId").unwrap_or("unknown"),
                age_from(child.get("updatedAtMs"), now_ms), paths.len()));
        }
    }
    let verdicts = records(value.get("verdicts"));
    let verdict_count = number_value(value.get("verdictCount"))
        .map(number_display)
        .unwrap_or_else(|| verdicts.len().to_string());
    lines.push(format!("verdicts: {verdict_count}"));
    if partition_parent {
        for partition in value
            .get("partitionVerdicts")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            // The full synthesis lives in the partition's output file; the
            // detail view lists only its recommendations, to stay short.
            lines.push(format!(
                "Partition {} verdict banked. Output: {}",
                partition["partitionId"],
                partition["outputPath"]
                    .as_str()
                    .filter(|path| !path.is_empty())
                    .unwrap_or("no output file"),
            ));
            lines.extend(
                partition["verdict"]["recommendation"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(|recommendation| format!("- {recommendation}")),
            );
        }
        for partition in value
            .get("lostPartitions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            lines.push(format!(
                "Unreviewed partition {}: {}. Output: {}",
                partition["partitionId"],
                partition["terminalReason"]
                    .as_str()
                    .unwrap_or("no reason recorded"),
                partition["outputPath"]
                    .as_str()
                    .filter(|path| !path.is_empty())
                    .unwrap_or("no output file")
            ));
        }
    }
    if !verdicts.is_empty() {
        lines.push("member | status | round".to_string());
        lines.extend(verdicts.iter().map(|verdict| format_verdict(verdict)));
    }
    render_spec_findings(value, &mut lines);
    if let Some(reason) = map_string(value, "holdingReason") {
        lines.push(format!("holding reason: {reason}"));
    }
    if let Some(holding) = map_string(value, "holding") {
        lines.push(holding.to_string());
    }
    // Views produced before the count was split carry only the record count under
    // its old name; they render exactly as they did then.
    if let Some(count) = number_value(value.get("recordedChairRulings")) {
        lines.push(format!("recorded chair rulings: {}", number_display(count)));
    }
    // Ledger records and the rulings inside them are different numbers: one
    // supplied rulings file is a single record holding many rulings.
    if let Some(records) = number_value(value.get("recordedChairRulingRecords")) {
        let items = number_value(value.get("recordedChairRulingItems"))
            .map(number_display)
            .unwrap_or_else(|| "?".to_string());
        lines.push(format!(
            "chair rulings: {items} in {} ledger records",
            number_display(records)
        ));
    }
    if let Some(withdrawals) = value.get("withdrawnRulings").and_then(Value::as_array) {
        for withdrawal in withdrawals {
            lines.push(format!(
                "ruling {}: withdrawn by {} at {} (campaign {})",
                withdrawal["rulingId"].as_str().unwrap_or("?"),
                withdrawal["withdrawnBy"].as_str().unwrap_or("?"),
                withdrawal["withdrawnAtMs"],
                withdrawal["campaignId"].as_str().unwrap_or("?")
            ));
        }
    }
    if let Some(application) = object(value.get("rulingApplication")) {
        let status = application
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("?");
        if status != "not_applicable" {
            let detail = match status {
                "applied" => application
                    .get("appliedSections")
                    .and_then(Value::as_array)
                    .map(|sections| {
                        let names = sections
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>();
                        if names.is_empty() {
                            " (no section changed)".to_string()
                        } else {
                            format!(" to {}", names.join(", "))
                        }
                    })
                    .unwrap_or_default(),
                "failed" | "fallback" => application
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(|reason| {
                        format!(
                            "; application failed: {reason}; campaign {}",
                            if application.get("parked").and_then(Value::as_bool) == Some(true) {
                                "parked"
                            } else {
                                "not parked (historical outcome)"
                            }
                        )
                    })
                    .unwrap_or_default(),
                "unreadable" => application
                    .get("error")
                    .and_then(Value::as_str)
                    .map(|error| format!("; {SPEC_DOCUMENT_UNREADABLE_LINE} {error}"))
                    .unwrap_or_default(),
                _ => String::new(),
            };
            let report_suffix = match (status, map_string(application, "reportPath")) {
                // A pending pass has no final report yet: the refire reply names
                // the future path, and this detail view does the same so the
                // reading head does not look for a missing file. Staging and
                // finalization only write the file and post no wake or notice
                // for it.
                ("pending", Some(path)) => format!(
                    "; report not written yet: it goes to {path} when the ruling pass runs, with no separate wake when it lands"
                ),
                (_, Some(path)) => format!("; report: {path}"),
                (_, None) => String::new(),
            };
            lines.push(format!(
                "ruling application (before round 0, not a round): {status}{detail}{report_suffix}"
            ));
        }
    }
    if let Some(size_line) = map_string(value, "specSizeLine") {
        lines.push(size_line.to_string());
    }
    if let Some(error) = map_string(value, "specDocumentError") {
        lines.push(format!("{SPEC_DOCUMENT_UNREADABLE_LINE} {error}"));
    }
    if let Some(ask) =
        object(value.get("pendingAsk")).or_else(|| object(value.get("pendingOwnerAsk")))
    {
        render_pending_decision_section(&mut lines, ask, value);
    } else if let Some(ask_id) = map_string(value, "pendingAskId") {
        lines.push(format!("pending ask: {ask_id}"));
    }
    let synthesis = object(value.get("synthesis"));
    if synthesis
        .and_then(|row| row.get("present"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        let mechanical = synthesis
            .and_then(|row| row.get("mechanical"))
            .and_then(Value::as_bool)
            == Some(true);
        lines.push(format!(
            "synthesis: {}",
            if mechanical { "mechanical" } else { "model" }
        ));
    }
    let synthesis_sentinels = synthesis
        .map(|row| string_values(row.get("sentinels")))
        .unwrap_or_default();
    let sentinels = if synthesis_sentinels.is_empty() {
        string_values(value.get("sentinels"))
    } else {
        synthesis_sentinels
    };
    if !sentinels.is_empty() {
        lines.push(format!("sentinels: {}", sentinels.join(", ")));
    }
    if partition_parent && matches!(phase, "await_children" | "synthesize") {
        lines.push("synthesis: pending partition aggregation".to_string());
        lines.push("notify: sent after partition aggregation and parent completion".to_string());
    } else if let Some(status) =
        object(value.get("notify")).and_then(|row| map_string(row, "status"))
    {
        let status =
            if status == "not_created" && !matches!(phase, "done" | "failed" | "superseded") {
                "on completion"
            } else {
                status
            };
        lines.push(format!("notify: {status}"));
    }
    if let Some(path) = map_string(value, "outputPath") {
        lines.push(format!("output: {path}"));
    }
    lines.join("\n")
}

pub fn extract_report_path(text: &str) -> Option<&str> {
    for prefix in [
        "full findings remain in ",
        "candidate is persisted at ",
        "Round report: ",
        "round report: ",
        "report: ",
    ] {
        if let Some(pos) = text.find(prefix) {
            let remainder = &text[pos + prefix.len()..];
            let first_token = remainder
                .lines()
                .next()
                .unwrap_or(remainder)
                .trim()
                .trim_end_matches('.');
            if !first_token.is_empty() {
                return Some(first_token);
            }
        }
    }
    for word in text.split_whitespace() {
        let clean = word.trim_matches(|c: char| {
            c == '('
                || c == ')'
                || c == '['
                || c == ']'
                || c == '<'
                || c == '>'
                || c == '"'
                || c == '\''
                || c == '`'
        });
        let clean = clean.trim_end_matches(|c: char| c == '.' || c == ',' || c == ';');
        if (clean.ends_with(".md") || clean.contains("task-outputs"))
            && (clean.contains('/') || clean.contains('\\'))
        {
            return Some(clean);
        }
    }
    None
}

fn render_pending_decision_section(
    lines: &mut Vec<String>,
    ask: &Map<String, Value>,
    value: &Map<String, Value>,
) {
    lines.push("Waiting for your decision:".to_string());
    let ask_id = map_string(ask, "requestID")
        .or_else(|| map_string(ask, "requestId"))
        .or_else(|| map_string(ask, "request_id"))
        .or_else(|| map_string(value, "pendingAskId"))
        .unwrap_or("unknown");
    lines.push(format!("ask id: {ask_id}"));
    if let Some(question) = map_string(ask, "question") {
        lines.push(format!("question: {question}"));
    }
    let options = ask
        .get("options")
        .and_then(Value::as_array)
        .map(|options| {
            options
                .iter()
                .filter_map(Value::as_object)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if !options.is_empty() {
        lines.push("options:".to_string());
        for opt in options {
            let label = map_string(opt, "label").unwrap_or_default();
            let recommended = opt
                .get("recommended")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if recommended {
                lines.push(format!("- {label} (recommended)"));
            } else {
                lines.push(format!("- {label}"));
            }
        }
    }
    if let Some(context) = map_string(ask, "context") {
        lines.push(format!("context: {context}"));
    }
    let report_path = map_string(ask, "reportPath")
        .or_else(|| map_string(ask, "report_path"))
        .or_else(|| map_string(value, "reportPath"))
        .or_else(|| map_string(value, "report_path"))
        .map(String::from)
        .or_else(|| {
            map_string(ask, "context")
                .and_then(extract_report_path)
                .map(String::from)
        })
        .or_else(|| {
            map_string(ask, "question")
                .and_then(extract_report_path)
                .map(String::from)
        });
    if let Some(ref path) = report_path {
        lines.push(format!("report: {path}"));
    }
    // The campaign's id can't say which of several open questions an answer is for.
    let answer_id = if records(value.get("pendingAsks")).len() > 1 {
        Some(ask_id)
    } else {
        map_string(value, "consultId").or_else(|| map_string(value, "consult_id"))
    };
    if let Some(id) = answer_id {
        lines.push(format!(
            "how to answer: work(action=\"prompt\", id=\"{id}\", prompt=\"<option or rulings>\")"
        ));
    } else {
        lines.push("how to answer: find the campaign with work(action=\"list\"), then work(action=\"prompt\", id=\"<campaign id>\", prompt=\"<option or rulings>\")".to_string());
    }
}

/// The reply to a cancel that ended a consult with results: a finished part of a
/// split consult makes it done. `None` when the cancel left nothing to read.
pub fn canceled_consult_with_result(consult_id: &str, reply: &Value) -> Option<String> {
    (string_field(reply, "phase") == Some("done")).then(|| {
        format!(
            "Stopped the rest of consult {consult_id}. What was finished counts, and its result is ready: athena(action=\"show\", consult_id=\"{consult_id}\")."
        )
    })
}

/// The reply to a cancel that lost against the consult's own steps every time.
/// Nothing is stored that would cancel it later.
pub fn consult_not_canceled(consult_id: &str) -> String {
    format!(
        "Consult {consult_id} wasn't cancelled: it was moving to its next step at that moment. Cancel it again."
    )
}

fn render_cancel_outcome(consult_id: &str, reply: &Value) -> String {
    match string_field(reply, "state") {
        Some("canceled") => canceled_consult_with_result(consult_id, reply)
            .unwrap_or_else(|| format!("Athena consult {consult_id}: canceled.")),
        Some("already_terminal") => {
            let phase = string_field(reply, "phase").unwrap_or("terminal");
            let reason = string_field(reply, "terminalReason")
                .map(|reason| format!(", reason={reason}"))
                .unwrap_or_default();
            format!("Athena consult {consult_id}: already terminal (state={phase}{reason}).")
        }
        Some("cancel_recorded") => {
            format!("Athena consult {consult_id}: cancel recorded and being driven.")
        }
        Some("racing") => consult_not_canceled(consult_id),
        _ => format!(
            "Athena consult {consult_id}: cancellation outcome is unknown and reconciling. The consult's terminal wake will report the outcome; call athena(action=\"show\", consult_id=\"{consult_id}\") later only if you need the status before that wake."
        ),
    }
}

pub fn render_not_found(consult_id: &str) -> String {
    format!("Athena consult {consult_id} was not found.")
}

#[cfg(test)]
mod ruling_count_render_tests {
    use serde_json::json;

    use super::render_view;

    #[test]
    fn parked_spec_campaign_lists_as_parked_with_its_round() {
        let rendered = render_view(&json!({
            "operation": "list",
            "now_ms": 0,
            "reply": {"consults": [{
                "consultId": "ct_parked",
                "kind": "spec",
                "phase": "fanout",
                "holdingReason": "escalation_parked",
                "holdingPhase": "escalation_parked",
                "holdingRound": 3,
                "enginePhase": "fanout",
                "engineRound": 4,
                "verdictCount": 12,
                "evidenceCount": 187
            }]}
        }))
        .unwrap();
        assert!(
            rendered.contains(
                "Open (1):\nct_parked · spec · parked: escalation_parked (round 3), waiting for refire · unknown\n"
            ),
            "{rendered}"
        );
        // The list is a glance: the engine phase and holding reason stay in the detail view.
        assert!(!rendered.contains("engine state"), "{rendered}");
        assert!(!rendered.contains("running"), "{rendered}");
        assert!(!rendered.contains("holding reason:"), "{rendered}");
    }

    #[test]
    fn running_consult_lists_as_one_open_line() {
        let rendered = render_view(&json!({
            "operation": "list",
            "now_ms": 0,
            "reply": {"consults": [{
                "consultId": "ct_running",
                "kind": "spec",
                "phase": "fanout",
                "verdictCount": 2,
                "evidenceCount": 5
            }]}
        }))
        .unwrap();
        assert_eq!(
            rendered,
            "Open (1):\nct_running · spec · running (fanout) · unknown\nRecent finished: none\nOpen one for its panel, seats and full reason: athena(action=\"show\", consult_id=\"ct_...\")."
        );
    }

    #[test]
    fn seating_causes_show_in_detail_and_stay_out_of_the_list() {
        let causes = "requested 4, seated 2: size_reduced; causes: 2 quota_exhausted; near-misses: kimi-code-plan-global/k3: quota_exhausted, xai/grok-4.7: quota_exhausted";
        let row = json!({
            "consultId": "ct_seating",
            "executedPlan": {"class": "SPEC"},
            "panelSeating": {"summary": "panel=4 requested, 2 seated: size_reduced", "shortfallText": causes}
        });
        let detail =
            render_view(&json!({"operation": "detail", "now_ms": 0, "reply": row.clone()}))
                .unwrap();
        assert!(detail.contains(&format!("panel: {causes}")), "{detail}");
        let list =
            render_view(&json!({"operation": "list", "now_ms": 0, "reply": {"consults": [row]}}))
                .unwrap();
        assert!(!list.contains("panel:"), "{list}");
        assert!(!list.contains(causes), "{list}");
    }

    #[test]
    fn detail_names_ruling_records_items_and_the_ruling_application_leg() {
        let rendered = render_view(&json!({
            "operation": "detail",
            "now_ms": 1_000_000,
            "reply": {
                "consultId": "ct_x",
                "kind": "spec",
                "phase": "fanout",
                "attempts": [
                    {"attemptId": "a", "phase": "fanout", "round": 0, "leg": "ruling_application",
                     "subjectKey": "spec-aggregator-ruling-application", "state": "replied",
                     "startedAtMs": 1_000_000},
                    {"attemptId": "b", "phase": "fanout", "round": 0,
                     "subjectKey": "slot0:p/m", "state": "sent", "startedAtMs": 1_000_000}
                ],
                "recordedChairRulingRecords": 2,
                "recordedChairRulingItems": 7,
                "rulingApplication": {"status": "failed", "parked": true, "appliedSections": [],
                    "reason": "the ruling application pass failed after 2 attempts",
                    "countsAsRound": false, "attempts": []}
            }
        }))
        .unwrap();
        assert!(
            rendered.contains("chair rulings: 7 in 2 ledger records"),
            "{rendered}"
        );
        assert!(!rendered.contains("recorded chair rulings"), "{rendered}");
        assert!(rendered.contains(
            "ruling application (before round 0, not a round): failed; application failed: the ruling application pass failed after 2 attempts; campaign parked"
        ), "{rendered}");
        assert!(
            rendered
                .contains("spec-aggregator-ruling-application | ruling_application/r0 | replied"),
            "{rendered}"
        );
        assert!(rendered.contains("p/m | fanout/r0 | sent"), "{rendered}");
    }

    #[test]
    fn pending_ruling_application_names_the_missing_report_as_pending() {
        let path = "/tmp/consult-ct_pending/ruling-application.md";
        let rendered = render_view(&json!({
            "operation": "detail",
            "now_ms": 1_000_000,
            "reply": {
                "consultId": "ct_pending",
                "kind": "spec",
                "phase": "fanout",
                "rulingApplication": {"status": "pending", "countsAsRound": false,
                    "attempts": [], "reportPath": path}
            }
        }))
        .unwrap();
        assert!(
            rendered.contains(&format!(
                "; report not written yet: it goes to {path} when the ruling pass runs"
            )),
            "{rendered}"
        );
        assert!(
            rendered.contains("with no separate wake when it lands"),
            "{rendered}"
        );
        assert!(
            !rendered.contains(&format!("; report: {path}")),
            "{rendered}"
        );
    }
}

#[cfg(test)]
mod partition_progress_tests {
    use serde_json::json;

    use super::render_view;

    #[test]
    fn mixed_partition_children_show_progress_and_completion_expectations() {
        let rendered = render_view(&json!({
            "operation": "detail", "now_ms": 100_000,
            "reply": {
                "consultId": "parent", "kind": "verdict", "role": "partition_parent",
                "phase": "await_children", "startedAtMs": 0,
                "partitionPlan": {"partitions": [
                    {"partitionId": 1, "fileFence": ["a.rs", "b.rs", "c.rs", "d.rs"]},
                    {"partitionId": 2, "fileFence": ["e.rs"]},
                    {"partitionId": 3, "fileFence": ["f.rs"]},
                    {"partitionId": 4, "fileFence": []}
                ]},
                "partitionChildren": [
                    {"partitionId": 1, "consultId": "child-1", "phase": "fanout", "round": 4, "verdictCount": 14, "updatedAtMs": 90_000},
                    {"partitionId": 2, "consultId": "child-2", "phase": "done", "round": -1, "verdictCount": 9, "updatedAtMs": 80_000, "terminalReason": "completed"},
                    {"partitionId": 3, "consultId": "child-3", "phase": "merge", "round": 3, "verdictCount": 11, "updatedAtMs": 70_000},
                    {"partitionId": 4, "consultId": "child-4", "phase": "synthesize", "round": -1, "verdictCount": 12, "updatedAtMs": 60_000}
                ], "notify": {"status": "not_created"}
            }
        })).unwrap();
        assert!(rendered.contains("phase: await_children — waiting for 3 of 4 partitions (p1 round 4, p3 round 3, p4)"), "{rendered}");
        assert!(rendered.contains("p1: child-1 | fanout round 4 | 14 verdicts | updated 10s ago | fence: 4 files (a.rs, b.rs, c.rs, ...)"), "{rendered}");
        assert!(rendered.contains("p2: child-2 | done | 9 verdicts | updated 20s ago; terminal reason: completed | fence: 1 files (e.rs)"), "{rendered}");
        assert!(rendered.contains("p3: child-3 | merge round 3 | 11 verdicts | updated 30s ago | fence: 1 files (f.rs)"), "{rendered}");
        assert!(
            rendered.contains(
                "p4: child-4 | synthesize | 12 verdicts | updated 40s ago | fence: 0 files ()"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("synthesis: pending partition aggregation"),
            "{rendered}"
        );
        assert!(
            rendered.contains("notify: sent after partition aggregation and parent completion"),
            "{rendered}"
        );
        assert!(!rendered.contains("notify: not_created"), "{rendered}");
    }

    #[test]
    fn attachment_resolution_notes_do_not_claim_empty_file_contents() {
        for mode in [
            "mentioned, not attached",
            "attached foreign",
            "skipped (binary)",
        ] {
            let named = json!({"path": "docs/contract.md", "mode": mode, "bytes": 0, "tokens": 0});
            assert_eq!(
                super::format_named_path(named.as_object().unwrap()),
                format!("- docs/contract.md: {mode}")
            );
        }
    }

    #[test]
    fn standalone_detail_distinguishes_pending_and_absent_completion_wakes() {
        let mut input = json!({"operation": "detail", "now_ms": 100_000, "reply": {
            "consultId": "standalone", "phase": "fanout", "round": 3,
            "startedAtMs": 0, "callerSession": "caller", "notify": {"status": "not_created"}
        }});
        assert_eq!(render_view(&input).unwrap(), "Athena consult: standalone\nkind: verdict\nphase: fanout (round 3)\nage: 1m\ncaller: caller\nattempts: 0\nevidence: 0\nverdicts: 0\nnotify: on completion");
        input["reply"]["phase"] = json!("done");
        assert!(render_view(&input).unwrap().contains("notify: not_created"));
    }

    /// A head reading the view must see what its review is based on: a gather
    /// that never succeeded is named on its own line after the evidence count.
    #[test]
    fn detail_names_the_gather_provenance_under_the_evidence_count() {
        let input = json!({"operation": "detail", "now_ms": 100_000, "reply": {
            "consultId": "spec-no-gather", "phase": "fanout", "round": 0,
            "startedAtMs": 0, "callerSession": "caller",
            "evidence": {"count": 43, "unitKinds": {"include": 43}},
            "gatherProvenance": {
                "status": "none_succeeded",
                "text": "gather: none succeeded (5 attempts); review runs on 43 included files only"
            }
        }});
        let rendered = render_view(&input).unwrap();
        assert!(
            rendered.contains("evidence: 43 (include=43)\ngather: none succeeded (5 attempts); review runs on 43 included files only\n"),
            "{rendered}"
        );
    }
}

#[cfg(test)]
mod pending_owner_ask_render_tests {
    use serde_json::json;

    use super::render_view;

    #[test]
    fn athena_view_detail_renders_stored_routing_wait_only_when_present() {
        let mut input = json!({"operation":"detail", "now_ms":1_000_000,
            "reply":{"consultId":"ct_wait", "kind":"verdict", "phase":"synthesize"}});
        let without = render_view(&input).unwrap();
        assert!(!without.contains("waiting: pinned model"));
        input["reply"]["routingWait"] = json!({
            "reason":"quota_exhausted", "retry_at":1_794_852_030_370_i64,
            "pinned_route":{"route":"anthropic/claude-opus-5-5", "owner_notified":true}});
        let with = render_view(&input).unwrap();
        let added: Vec<_> = with
            .lines()
            .filter(|line| !without.lines().any(|old| old == *line))
            .collect();
        assert_eq!(added.len(), 1);
        assert_eq!(
            added[0],
            "waiting: pinned model anthropic/claude-opus-5-5 refused by routing (quota_exhausted); core asks again at 2026-11-16T18:00:30Z; caller told: yes"
        );
        input["reply"]["routingWait"]["pinned_route"]["owner_notified"] = json!(false);
        assert!(render_view(&input)
            .unwrap()
            .contains("caller told: not yet"));
    }

    #[test]
    fn athena_view_selection_readiness_is_not_a_pinned_model_refusal() {
        for (reason, why) in [
            (
                "catalog_withdrawn",
                "waiting: The model list isn't trusted right now, so no model can be chosen.",
            ),
            (
                "routing_not_ready",
                "waiting: Routing is just starting and can't choose a model yet.",
            ),
        ] {
            let input = json!({"operation":"detail", "now_ms":1_000_000,
                "reply":{"consultId":"ct_wait", "kind":"verdict", "phase":"synthesize",
                    "routingWait":{"reason":reason,"retry_at":1_794_852_030_370_i64,"deadline":1_794_853_000_000_i64}}});
            let rendered = render_view(&input).unwrap();
            assert!(
                rendered.contains(&format!(
                    "{why} Prefrontal asks again at 2026-11-16T18:00:30Z and continues by itself."
                )),
                "{rendered}"
            );
            assert!(!rendered.contains("pinned model"), "{rendered}");
        }
    }

    #[test]
    fn athena_view_detail_renders_pending_owner_ask_section() {
        let consult_id = "ct_fa4e0000-0000-4000-8000-000000000026";
        let ask_id = "owner-loop-ct_fa4e0000-0000-4000-8000-000000000026-r2";
        let report_path = "/workspace/.cortexkit/prefrontal/task-outputs/consult-ct_fa4e0000-0000-4000-8000-000000000026/owner-loop-round-2.md";
        let question = "Campaign reached an owner decision point after round 2.\nTrajectory: 0-1-2\nDistinct blocking count: 3\nRound report: /workspace/.cortexkit/prefrontal/task-outputs/consult-ct_fa4e0000-0000-4000-8000-000000000026/owner-loop-round-2.md";
        let context =
            format!("Owner-loop decision for spec round 2; full findings remain in {report_path}.");

        let rendered = render_view(&json!({
            "operation": "detail",
            "now_ms": 1_000_000,
            "reply": {
                "consultId": consult_id,
                "kind": "spec",
                "phase": "escalation_parked",
                "pendingAskId": ask_id,
                "pendingAsk": {
                    "requestID": ask_id,
                    "question": question,
                    "context": context,
                    "options": [
                        { "label": "continue 1 more rounds", "recommended": false },
                        { "label": "fold and mint as-is", "recommended": false },
                        { "label": "park for chair rulings", "recommended": true }
                    ]
                }
            }
        }))
        .unwrap();

        assert!(
            rendered.contains("Waiting for your decision:"),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("ask id: {ask_id}")),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("question: {question}")),
            "{rendered}"
        );
        assert!(rendered.contains("options:"), "{rendered}");
        assert!(rendered.contains("- continue 1 more rounds"), "{rendered}");
        assert!(rendered.contains("- fold and mint as-is"), "{rendered}");
        assert!(
            rendered.contains("- park for chair rulings (recommended)"),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("context: {context}")),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("report: {report_path}")),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "how to answer: work(action=\"prompt\", id=\"{consult_id}\", prompt=\"<option or rulings>\")"
            )),
            "{rendered}"
        );
    }

    #[test]
    fn athena_view_detail_renders_the_last_provider_refusal_reason() {
        let rendered = render_view(&json!({
            "operation": "detail",
            "now_ms": 1_000_000,
            "reply": {
                "consultId": "ct_spec_parked",
                "kind": "spec",
                "phase": "merge",
                "lastRefusalReason": "request_invalid: provider: The compiled grammar is too large."
            }
        }))
        .unwrap();
        assert!(
            rendered.contains(
                "last refusal: request_invalid: provider: The compiled grammar is too large."
            ),
            "{rendered}"
        );
    }

    #[test]
    fn athena_view_detail_with_no_pending_ask_renders_as_today() {
        let consult_id = "ct_clean";
        let rendered = render_view(&json!({
            "operation": "detail",
            "now_ms": 1_000_000,
            "reply": {
                "consultId": consult_id,
                "kind": "spec",
                "phase": "fanout"
            }
        }))
        .unwrap();

        assert!(
            !rendered.contains("Waiting for your decision"),
            "{rendered}"
        );
        assert!(!rendered.contains("pending ask:"), "{rendered}");
        assert!(!rendered.contains("how to answer:"), "{rendered}");
    }
}

#[cfg(test)]
mod unreadable_seating_tests {
    use super::render_view;
    use serde_json::json;

    #[test]
    fn athena_view_renders_unknown_seating_in_detail_only() {
        let unknown = "requested 4, seated unknown: panel_unavailable";
        let row = json!({
            "consultId": "ct_unknown_seating",
            "executedPlan": {"class": "SPEC"},
            "panelSeating": {
                "requested": 4,
                "seated": null,
                "summary": "panel=4 requested, seated unknown",
                "shortfallText": unknown
            }
        });
        let detail =
            render_view(&json!({"operation": "detail", "now_ms": 0, "reply": row.clone()}))
                .unwrap();
        assert!(detail.contains(&format!("panel: {unknown}")), "{detail}");
        assert!(!detail.contains("seated 0"), "{detail}");
        // The list line carries no panel facts at all, so it cannot misstate seating.
        let list =
            render_view(&json!({"operation": "list", "now_ms": 0, "reply": {"consults": [row]}}))
                .unwrap();
        assert!(!list.contains("panel:"), "{list}");
        assert!(!list.contains(unknown), "{list}");
        assert!(!list.contains("seated"), "{list}");
    }
}

#[cfg(test)]
mod consult_list_glance_tests {
    use super::render_view;
    use serde_json::{json, Value};

    fn list(reply: Value) -> String {
        render_view(&json!({"operation": "list", "now_ms": 7_200_000, "reply": reply})).unwrap()
    }

    #[test]
    fn open_and_recent_finished_sections_show_one_line_per_consult() {
        let long_reason = format!("panel refused: {}", "x".repeat(200));
        let rendered = list(json!({
            "consults": [
                {"consultId": "ct_open", "kind": "verdict", "phase": "fanout",
                 "startedAtMs": 3_600_000, "pendingAskId": "ask_1",
                 "panelSeating": {"summary": "panel=4 requested, 2 seated"},
                 "verdictCount": 2, "evidenceCount": 9, "callerSession": "ses_head"},
                {"consultId": "ct_failed", "kind": "verdict", "phase": "failed",
                 "startedAtMs": 0, "failureReason": long_reason},
                {"consultId": "ct_done", "kind": "campaign", "phase": "done",
                 "startedAtMs": 0, "outputPath": "/tmp/ct_done/report.md",
                 "pendingAskId": "ask_stale"}
            ],
            "finishedTotal": 12
        }));
        let cut = format!(
            "panel refused: {}…",
            "x".repeat(160 - "panel refused: ".len())
        );
        assert_eq!(
            rendered,
            format!(
                "Open (1):\n\
                 ct_open · verdict · running (fanout) · 1h · waiting on ask_1\n\
                 Recent finished (2 of 12):\n\
                 ct_failed · verdict · failed · 2h · {cut}\n\
                 ct_done · campaign · done · 2h · output: /tmp/ct_done/report.md\n\
                 Open one for its panel, seats and full reason: athena(action=\"show\", consult_id=\"ct_...\")."
            )
        );
    }

    #[test]
    fn empty_sections_use_their_none_forms() {
        assert_eq!(
            list(json!({"consults": [], "finishedTotal": 0})),
            "Open: none\nRecent finished: none"
        );
        let only_finished = list(json!({
            "consults": [{"consultId": "ct_done", "kind": "verdict", "phase": "done", "startedAtMs": 0}],
            "finishedTotal": 1
        }));
        assert_eq!(
            only_finished,
            "Open: none\nRecent finished (1 of 1):\nct_done · verdict · done · 2h\nOpen one for its panel, seats and full reason: athena(action=\"show\", consult_id=\"ct_...\")."
        );
    }

    #[test]
    fn superseded_counts_as_finished_and_at_most_five_finished_show() {
        let mut consults = vec![json!({
            "consultId": "ct_superseded", "kind": "verdict", "phase": "superseded",
            "terminalReason": "superseded by ct_next", "startedAtMs": 0
        })];
        consults.extend((0..6).map(|n| {
            json!({"consultId": format!("ct_done_{n}"), "kind": "verdict", "phase": "done", "startedAtMs": 0})
        }));
        let rendered = list(json!({"consults": consults}));
        assert!(
            rendered.starts_with("Open: none\nRecent finished (5 of 7):\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("ct_superseded · verdict · superseded (superseded by ct_next) · 2h"),
            "{rendered}"
        );
        assert!(rendered.contains("ct_done_3"), "{rendered}");
        assert!(!rendered.contains("ct_done_4"), "{rendered}");
    }
}
