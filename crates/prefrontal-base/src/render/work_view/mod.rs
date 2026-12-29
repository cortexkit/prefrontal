//! Work list, show, and action-value rendering owned by the manager module.

use crate::clock::{age_since, compact_duration};
use crate::delivery_review::MutationEvidenceSummary;
use serde_json::{json, Map, Value};

mod fence_waits;
mod routing;
mod settle_reply;
mod show_header;
pub mod transcript;

pub use fence_waits::{fence_wait_summaries, mint_wait_notice};

pub const OP_RENDER_SCOPED_LIST: &str = "work.render_scoped_list";
pub const OP_RENDER_SHOW: &str = "work.render_show";
pub const OP_RENDER_VALUE: &str = "work.render_value";

/// A targeted read keeps the work item's title and file scope but leaves its
/// description, acceptance criteria, and owner amendments for plain `show`.
pub fn omit_targeted_work_show_brief(value: &mut Value, selectors: &Value) -> bool {
    let full_range = selectors["delivery"] == "full" && selectors.get("range").is_some();
    if !full_range
        && !["transcript_message", "transcript_filter", "paths"]
            .iter()
            .any(|key| selectors.get(key).is_some())
    {
        return false;
    }
    let Some(composite) = value.as_object_mut() else {
        return false;
    };
    let mut omitted = composite.remove("ownerAddenda").is_some();
    if let Some(item) = composite.get_mut("item").and_then(Value::as_object_mut) {
        omitted |= item.remove("description").is_some();
        omitted |= item.remove("acceptanceCriteria").is_some();
    }
    omitted
}

/// The most that open questions may take above one message of the transcript.
const ASKS_ABOVE_MESSAGE_BYTES: usize = 8 * 1024;

fn omitted_brief_line(id: &str) -> String {
    format!(
        "Brief and owner amendments left out of this targeted read; work(action=\"show\", id={}) prints them.",
        json!(id)
    )
}

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        OP_RENDER_SCOPED_LIST | OP_RENDER_SHOW | OP_RENDER_VALUE
    )
}

/// Name the paths two slice fences share: at most three, joined with ", ",
/// then how many more there are.
pub fn shared_fence_paths_phrase(shared_paths: &[String]) -> String {
    let shown = shared_paths
        .iter()
        .take(3)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    match shared_paths.len().saturating_sub(3) {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

/// One line for a wait that mint added because two slices' fences overlap,
/// where the plan itself did not order the slices.
pub fn fence_wait_line(slice: &str, waits_for: &str, shared_paths: &[String]) -> String {
    format!(
        "{slice} waits for {waits_for} because both fences include {}. Mint added this wait; the plan did not order these slices.",
        shared_fence_paths_phrase(shared_paths)
    )
}

/// The readiness line `work(show)` prints for one campaign row.
pub fn campaign_row_line(row: &Value) -> String {
    show_header::campaign_row_line(row)
}

pub use show_header::page_spec_campaign_show;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderError {
    pub code: &'static str,
    pub message: String,
}

impl RenderError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

pub fn dispatch(method: &str, input: &Value) -> Result<Value, RenderError> {
    let rendered_text = match method {
        OP_RENDER_SCOPED_LIST => {
            let value = input
                .get("value")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    RenderError::invalid("work.render_scoped_list requires object value")
                })?;
            let now_ms = required_now_ms(input, method)?;
            render_scoped_list(value, now_ms)
        }
        OP_RENDER_SHOW => return render_show(input, None),
        OP_RENDER_VALUE => {
            let label = input
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("result");
            let mut rendered =
                render_action_value(input.get("value").unwrap_or(&Value::Null), label);
            if let Some(head) = input
                .get("expected_integration_head")
                .or_else(|| input.get("expectedIntegrationHead"))
                .and_then(Value::as_str)
                .filter(|head| !head.is_empty())
            {
                rendered.push_str("\nexpected_integration_head: ");
                rendered.push_str(head);
            }
            rendered
        }
        other => {
            return Err(RenderError {
                code: "unknown_method",
                message: format!("unknown method '{other}'"),
            });
        }
    };
    let rendered_text = crate::delivery_review::cap_tool_reply_text(rendered_text);
    Ok(json!({ "rendered_text": rendered_text }))
}

pub(crate) fn render_show(
    input: &Value,
    evidence_summary: Option<MutationEvidenceSummary>,
) -> Result<Value, RenderError> {
    render_show_with_review_start(input, evidence_summary, None)
}

pub(crate) fn render_show_with_review_start(
    input: &Value,
    evidence_summary: Option<MutationEvidenceSummary>,
    review_start: Option<&std::sync::OnceLock<usize>>,
) -> Result<Value, RenderError> {
    let now_ms = required_now_ms(input, OP_RENDER_SHOW)?;
    if let Some(page) = render_claims_page(input) {
        return Ok(page);
    }
    let mut value = input.get("value").unwrap_or(&Value::Null).clone();
    if let Some(composite) = value.as_object_mut() {
        composite.remove("runningTool");
    }
    let omitted_brief = omit_targeted_work_show_brief(&mut value, input);
    let mut shown = render_work_show_selected(
        &value,
        now_ms,
        input.get("delivery").and_then(Value::as_str),
        evidence_summary,
        review_start,
    );
    if omitted_brief {
        let id = string(value.pointer("/item/id")).unwrap_or("?");
        shown.push('\n');
        shown.push_str(&omitted_brief_line(id));
    }
    Ok(json!({"rendered_text": crate::delivery_review::cap_tool_reply_text(shown)}))
}

fn render_claims_page(input: &Value) -> Option<Value> {
    if !crate::delivery_review::is_claims_page_request(input, "paths") {
        return None;
    }
    // Read just the requested claims page, not another copy of the full delivery review.
    if let Some(text) = string(input.pointer("/value/deliveryReview")) {
        return Some(json!({"rendered_text":text}));
    }
    // On a busy computer the read can run out of time. Saying that the review has no pages
    // would send the reader away from claims that the same call gives a moment later.
    let reasons = input
        .pointer("/value/omitted")?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    (!reasons.is_empty()).then(|| {
        json!({"rendered_text": format!(
            "The worker's claims couldn't be read: {}. Make the same call again.",
            reasons.join("; "),
        )})
    })
}

fn required_now_ms(input: &Value, method: &str) -> Result<i64, RenderError> {
    input
        .get("now_ms")
        .or_else(|| input.get("nowMs"))
        .and_then(Value::as_i64)
        .ok_or_else(|| RenderError::invalid(format!("{method} requires integer now_ms")))
}

/// The worker's history comes through `read`, which the runtime backs with its
/// runner transcript reader for every worker host. Pending asks are rendered from their stored fields, independently of transcript retention.
pub async fn render_show_with_transcript<Read, ReadFuture>(
    input: &Value,
    read: Read,
) -> Result<Value, RenderError>
where
    Read: FnMut(Value) -> ReadFuture,
    ReadFuture: std::future::Future<Output = Result<Value, String>>,
{
    render_show_with_transcript_and_evidence(input, None, None, read).await
}

pub(crate) async fn render_show_with_transcript_and_evidence<Read, ReadFuture>(
    input: &Value,
    evidence_summary: Option<MutationEvidenceSummary>,
    review_start: Option<&std::sync::OnceLock<usize>>,
    mut read: Read,
) -> Result<Value, RenderError>
where
    Read: FnMut(Value) -> ReadFuture,
    ReadFuture: std::future::Future<Output = Result<Value, String>>,
{
    let now_ms = required_now_ms(input, OP_RENDER_SHOW)?;
    let count = match input.get("transcript") {
        None => 0,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| RenderError::invalid("transcript must be an integer >= 0"))?,
    };
    let filter = input
        .get("transcript_filter")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| RenderError::invalid("transcript_filter must be a string"))
        })
        .transpose()?;
    let wants_listing = count > 0 || filter.is_some();
    let message_index = input
        .get("transcript_message")
        .map(|index| {
            index
                .as_i64()
                .filter(|index| *index >= 0 && *index < i64::MAX)
                .ok_or_else(|| {
                    RenderError::invalid(
                        "transcript_message must be an integer >= 0 and < i64::MAX",
                    )
                })
        })
        .transpose()?;
    let offset = input
        .get("offset")
        .map(|offset| {
            offset
                .as_u64()
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or_else(|| RenderError::invalid("offset must be an integer >= 0"))
        })
        .transpose()?
        .unwrap_or(0);
    if filter.is_some() && (message_index.is_some() || offset != 0) {
        return Err(RenderError::invalid(
            "transcript_filter cannot be combined with transcript_message or offset: list the matches first, then read one with transcript_message",
        ));
    }
    if message_index.is_some()
        && ["transcript", "delivery", "range", "paths"]
            .iter()
            .any(|key| input.get(key).is_some())
    {
        return Err(RenderError::invalid(
            "transcript_message cannot be combined with transcript or delivery selectors",
        ));
    }
    let mut value = input.get("value").unwrap_or(&Value::Null).clone();
    if let Some(composite) = value.as_object_mut() {
        composite.remove("runningTool");
    }
    if value.get("campaign").is_some() && value.get("rows").is_some() {
        if filter.is_some() {
            return Err(RenderError::invalid(
                "campaigns have no worker transcript to filter",
            ));
        }
        if message_index.is_some() {
            return Err(RenderError::invalid("campaigns have no worker transcript"));
        }
        return Ok(json!({
            "rendered_text": crate::delivery_review::cap_tool_reply_text(render_work_show_selected(
                &value,
                now_ms,
                input.get("delivery").and_then(Value::as_str),
                evidence_summary,
                review_start,
            ))
        }));
    }
    let omitted_brief = omit_targeted_work_show_brief(&mut value, input);
    let structured_len = wants_listing.then(|| {
        if omitted_brief {
            &value
        } else {
            &input["value"]
        }
        .to_string()
        .len()
    });
    let executions = value.get("executions").and_then(Value::as_array);
    let newest = executions.and_then(|rows| {
        value
            .get("newestExecutionId")
            .and_then(Value::as_str)
            .and_then(|id| {
                rows.iter()
                    .find(|row| string(row.get("backgroundTaskId")) == Some(id))
            })
            .or_else(|| rows.last())
    });
    let requested_id = string(value.get("requestedExecutionId"));
    let selected = match requested_id {
        Some(id) => executions.and_then(|rows| {
            rows.iter()
                .find(|row| string(row.get("backgroundTaskId")) == Some(id))
        }),
        None => newest,
    };
    let id = requested_id
        .or_else(|| input.get("transcriptId").and_then(Value::as_str))
        .or_else(|| value.pointer("/item/id").and_then(Value::as_str))
        .or_else(|| {
            newest
                .and_then(|row| row.get("backgroundTaskId"))
                .and_then(Value::as_str)
        })
        .unwrap_or("?")
        .to_string();
    let claims_page = crate::delivery_review::is_claims_page_request(input, "paths");
    if let Some(page) = render_claims_page(input) {
        return Ok(page);
    }
    let single_file_page =
        crate::delivery_review::selected_single::is_single_file_render_input(input);
    if message_index.is_none() && input.get("offset").is_some() && single_file_page {
        // The single-file diff is already paged at show time, not an ask.
    } else if message_index.is_none()
        && input.get("offset").is_some()
        && !claims_page
        && !["transcript", "delivery", "range", "paths"]
            .iter()
            .any(|key| input.get(key).is_some())
    {
        if let Some(ask) = selected
            .and_then(|row| row.get("pendingAsk"))
            .filter(|ask| !ask.is_null())
        {
            return Ok(
                json!({"rendered_text":show_header::ask_details(ask, &id, offset)?, "offset_consumed":true}),
            );
        }
    }
    // One file's review pages with or without a transcript beside it.
    let one_file = input["paths"]
        .as_array()
        .is_some_and(|paths| paths.len() == 1);
    if offset != 0 && input["delivery"] == "full" && !one_file {
        return Err(RenderError::invalid(
            "This review isn't paged, so leave out offset. Name a file in `paths` to read more of it.",
        ));
    }
    let transcript_execution = if wants_listing || message_index.is_some() {
        selected
    } else {
        newest
    };
    if let Some(index) = message_index {
        let mut sections = show_header::pending_ask_sections(&value);
        // An open question can fill a page by itself and would leave none for the message.
        if sections.iter().map(String::len).sum::<usize>() > ASKS_ABOVE_MESSAGE_BYTES {
            sections = vec![format!(
                "This work has an open question; work(action=\"show\", id={}) shows it.",
                json!(id)
            )];
        }
        if omitted_brief {
            sections.push(omitted_brief_line(&id));
        }
        let above = sections.join("\n");
        let text = match transcript_execution
            .and_then(|row| row.get("sessionId"))
            .and_then(Value::as_str)
            .filter(|session| !session.is_empty())
        {
            None => transcript_execution
                .and_then(routing::queue_line)
                .unwrap_or_else(|| "transcript unavailable: no worker session".into()),
            Some(session) => {
                // The host page API has different cursor directions on different worker substrates.
                // Passing the listed ordinal lets the reader resolve the same stored message on each.
                match read(json!({"session":session,"messageOrdinal":index})).await {
                    Ok(page) => transcript::render_message(&page, &id, index, offset, &above)?,
                    Err(reason) => format!("transcript unavailable: {reason}"),
                }
            }
        };
        let text = crate::delivery_review::cap_tool_reply_text(text);
        sections.push(text.clone());
        let rendered = crate::delivery_review::cap_tool_reply_text(sections.join("\n"));
        return Ok(
            json!({"rendered_text":rendered,"transcript_message":{"index":index,"text":text}}),
        );
    }
    let queued = transcript_execution.and_then(routing::queue_line);
    let wants_page = queued.is_none()
        && (wants_listing
            || transcript_execution.is_some_and(|row| {
                row.get("routingWait").is_none()
                    && row.get("projectCapWait").is_none()
                    && !string(row.get("state")).is_some_and(show_header::terminal)
            }));
    let rendered = if wants_page {
        Some(match transcript_execution {
            None => transcript::unavailable("no execution found"),
            Some(row) => match string(row.get("sessionId")).filter(|session| !session.is_empty()) {
                None => transcript::unavailable("no session"),
                Some(session) => {
                    let request = match filter {
                        Some(filter) => {
                            json!({"session":session,"limit":if count == 0 { 100 } else { count.min(100) },"filter":filter})
                        }
                        None => json!({"session":session,"limit":count.clamp(1, 100)}),
                    };
                    match read(request).await {
                        Ok(page) => transcript::render_for_item(&page, now_ms, &id),
                        Err(reason) => transcript::unavailable(&reason),
                    }
                }
            },
        })
    } else {
        None
    };
    // The work header describes the newest execution, not a historical transcript.
    if transcript_execution
        .zip(newest)
        .is_some_and(|(selected, newest)| std::ptr::eq(selected, newest))
    {
        if let (Some(composite), Some(tool)) = (
            value.as_object_mut(),
            rendered
                .as_ref()
                .and_then(|page| page.running_tool.as_ref()),
        ) {
            composite.insert("runningTool".into(), tool.clone());
        }
    }
    let mut sections = Vec::new();
    if input.get("transcriptOnly").and_then(Value::as_bool) != Some(true) {
        sections.push(render_work_show_selected(
            &value,
            now_ms,
            input.get("delivery").and_then(Value::as_str),
            evidence_summary,
            review_start,
        ));
    } else if let Some(queue) = queued {
        sections.push(queue);
    }
    if omitted_brief {
        sections.push(omitted_brief_line(&id));
    }
    if let Some(executions) = value.get("executions").and_then(Value::as_array) {
        for execution in executions {
            if input.get("transcriptOnly").and_then(Value::as_bool) == Some(true) {
                if let Some(wait) = execution.get("projectCapWait").and_then(Value::as_str) {
                    sections.push(wait.to_string());
                }
            }
            if let Some(wait) = execution.get("routingWait").and_then(Value::as_str) {
                sections.push(wait.to_string());
            }
            if let Some(notice) = execution.get("spendMoveNotice").and_then(Value::as_str) {
                sections.push(notice.to_string());
            }
        }
    }
    let mut text = sections
        .into_iter()
        .filter(|section| !section.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let mut reply = json!({});
    if wants_listing {
        let (listing, entries, omitted) = rendered.map_or_else(
            || (String::new(), vec![], 0),
            |rendered| {
                // Reserve space for the JSON keys, separator, and omission notice.
                let budget = crate::delivery_review::TOOL_REPLY_BYTE_LIMIT - 128;
                rendered.listing(
                    budget.saturating_sub(text.len()),
                    budget.saturating_sub(structured_len.unwrap_or(0)),
                )
            },
        );
        if !listing.is_empty() {
            if !text.is_empty() {
                text.push('\n');
            }
            text.push_str(&listing);
        }
        reply["transcript"] = json!(entries);
        if omitted > 0 {
            reply["transcript_omitted"] = json!(omitted);
        }
    }
    reply["rendered_text"] = json!(crate::delivery_review::cap_tool_reply_text(text));
    Ok(reply)
}

fn string(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str)
}

fn js_string(value: Option<&Value>) -> String {
    match value {
        None => "undefined".to_string(),
        Some(Value::Null) => "null".to_string(),
        Some(Value::Bool(value)) => value.to_string(),
        Some(Value::Number(value)) => value.to_string(),
        Some(Value::String(value)) => value.clone(),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| match value {
                Value::Null => String::new(),
                Value::Array(_) => js_string(Some(value)),
                Value::Object(_) => "[object Object]".to_string(),
                _ => js_string(Some(value)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Value::Object(_)) => "[object Object]".to_string(),
    }
}

/// Return the longest prefix within a UTF-16-unit budget without splitting a Rust `char`.
pub fn utf16_prefix_at_scalar_boundary(text: &str, max_units: usize) -> &str {
    let mut used_units = 0;
    let mut end = 0;
    for (byte_index, ch) in text.char_indices() {
        let char_units = ch.len_utf16();
        if char_units > max_units - used_units {
            break;
        }
        used_units += char_units;
        end = byte_index + ch.len_utf8();
    }
    &text[..end]
}

fn truncate_line(text: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    if text.encode_utf16().count() <= max {
        return text.to_string();
    }
    let prefix = utf16_prefix_at_scalar_boundary(text, max - 1);
    format!("{prefix}…")
}

/// Wall-clock time of an epoch-ms instant as `HH:MM UTC`.
fn utc_clock(at_ms: i64) -> String {
    let seconds_of_day = at_ms.div_euclid(1_000).rem_euclid(86_400);
    format!(
        "{:02}:{:02} UTC",
        seconds_of_day / 3_600,
        seconds_of_day % 3_600 / 60
    )
}

/// How long a running tool call has run. Whole minutes below two hours (`71m` reads faster
/// than `1h 11m` against the 30-minute stall threshold), the compact form past that.
fn tool_call_age(now_ms: i64, started_at_ms: i64) -> String {
    let elapsed_ms = now_ms.saturating_sub(started_at_ms).max(0);
    if (60_000..2 * 3_600_000).contains(&elapsed_ms) {
        format!("{}m", elapsed_ms / 60_000)
    } else {
        age_since(now_ms, started_at_ms)
    }
}

/// The tool call the worker is inside, as `(name, started_at_ms)`.
fn running_tool_call(row: &Map<String, Value>) -> Option<(&str, i64)> {
    let tool = row.get("runningToolCall")?.as_object()?;
    let name = string(tool.get("name"))
        .map(str::trim)
        .filter(|name| !name.is_empty())?;
    Some((name, tool.get("startedAtMs")?.as_i64()?))
}

fn long_running_tool_flag(name: &str, started_at_ms: i64, now_ms: i64) -> Option<String> {
    (now_ms.saturating_sub(started_at_ms) > 3_600_000).then(|| {
        format!(
            "open tool call: {name} · {}",
            tool_call_age(now_ms, started_at_ms)
        )
    })
}

fn execution_tool_flag(row: &Map<String, Value>, now_ms: i64) -> Option<String> {
    if string(row.get("state")).is_some_and(show_header::terminal) {
        return None;
    }
    let (name, started_at_ms) = running_tool_call(row)?;
    long_running_tool_flag(name, started_at_ms, now_ms)
}

#[cfg(test)]
mod owned_stall_tests;

pub fn annotate_owned_stalls(
    value: &mut Value,
    stalls: &std::collections::BTreeMap<
        String,
        prefrontal_core_store::owned_execution_stall::Stall,
    >,
) {
    match value {
        Value::Array(rows) => {
            for row in rows {
                annotate_owned_stalls(row, stalls);
            }
        }
        Value::Object(row) => {
            let stall = [
                "backgroundTaskId",
                "executionId",
                "id",
                "requestId",
                "consultId",
            ]
            .into_iter()
            .filter_map(|key| row.get(key).and_then(Value::as_str))
            .find_map(|id| stalls.get(id))
            .cloned();
            for child in row.values_mut() {
                annotate_owned_stalls(child, stalls);
            }
            if is_spend_limit_paused(row) {
                row.remove("ownedStall");
            } else if let Some(stall) = stall {
                row.insert("ownedStall".into(), json!(stall));
            }
        }
        _ => {}
    }
}

fn owned_stall_label(row: &Map<String, Value>) -> Option<String> {
    let stall = row.get("ownedStall")?;
    let at = stall.get("since_ms")?.as_i64()?;
    let reason = stall.get("reason")?.as_str()?;
    let at = chrono::DateTime::from_timestamp_millis(at)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| at.to_string());
    let why = match reason {
        "queued_send_not_admitted" => "a queued message is not admitted",
        "runner_ended_without_new_run" => "its run was cut off",
        "tool_call_running_long" => "a tool call is running long",
        "idle_without_declaration" => "idle without reporting",
        "wait_without_known_end" => "it waits, and nothing says until when",
        _ => "no movement",
    };
    Some(format!("stalled since {at}: {why}"))
}

fn is_spend_limit_paused(row: &Map<String, Value>) -> bool {
    row.contains_key("spendLimit")
        || ["pausedStatus", "runnerWait"].into_iter().any(|key| {
            string(row.get(key)) == Some(crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL)
        })
}

fn render_activity_line(row: &Map<String, Value>, now_ms: i64) -> Option<String> {
    if let Some(stall) = owned_stall_label(row) {
        return Some(stall);
    }
    if row.get("pausedStatus").is_some() || row.get("queue").is_some() {
        return None;
    }
    let last_activity = row.get("lastActivity")?.as_object()?;
    let at_ms = last_activity.get("atMs")?.as_i64()?;
    let age = compact_duration(now_ms.saturating_sub(at_ms) as f64 / 1_000.0);
    let tool_name = row
        .get("lastToolCall")
        .and_then(Value::as_object)
        .and_then(|tool| string(tool.get("name")))
        .map(str::trim)
        .filter(|name| !name.is_empty());
    // A running call refreshes the activity clock with its own updates, so its age would read
    // as seconds however long the call has run. Report when it started instead.
    let activity = if let Some((name, started_at)) = running_tool_call(row) {
        format!(
            "activity: in {name} for {} (started {})",
            tool_call_age(now_ms, started_at),
            utc_clock(started_at)
        )
    } else {
        tool_name.map_or_else(
            || format!("activity: {age} ago"),
            |name| format!("activity: {age} ago ({name})"),
        )
    };
    if string(row.get("productivity")) != Some("no_edits_since_launch") {
        return Some(activity);
    }
    Some(row.get("launchedAtMs").and_then(Value::as_i64).map_or_else(
        || format!("{activity} · no edits since launch"),
        |launched_at| {
            let since = compact_duration(now_ms.saturating_sub(launched_at) as f64 / 1_000.0);
            format!("{activity} · no edits since launch ({since})")
        },
    ))
}

/// The stall watchdog's finding for a running execution: `possibly stalled: …`, or for a call
/// queued behind other builds, `waiting for a compile slot: …`. The line is the watchdog's own
/// verdict (`stallWatch`, see `worker_liveness::stall_watchdog`), never recomputed here, so
/// `work list` and `work show` cannot disagree about whether a worker is stalled or which
/// thresholds apply.
fn render_stall_line(row: &Map<String, Value>, _now_ms: i64) -> Option<String> {
    if row.get("pausedStatus").is_some() {
        return None;
    }
    let watch = row.get("stallWatch")?.as_object()?;
    let summary = string(watch.get("summary"))?.trim();
    if summary.is_empty() {
        return None;
    }
    match string(watch.get("status")) {
        Some("waiting_for_compile_slot") => Some(format!("waiting for a compile slot: {summary}")),
        Some("progressing") => Some(format!("still progressing: {summary}")),
        Some("checking_build_slots") => {
            Some(format!("checking build-slot holder progress: {summary}"))
        }
        Some("build_slots_idle") => Some(format!("stalled: {summary}")),
        Some("tool_call_cut_off") => Some(format!("tool call cut off before it ran: {summary}")),
        _ => Some(format!("possibly stalled: {summary}")),
    }
}

/// Decimal byte sizes for operators: `4.2 GB`, `310.0 MB`, `512 B`.
fn human_bytes(bytes: u64) -> String {
    for (scale, unit) in [
        (1_000_000_000_000_u64, "TB"),
        (1_000_000_000, "GB"),
        (1_000_000, "MB"),
        (1_000, "KB"),
    ] {
        if bytes >= scale {
            return format!("{:.1} {unit}", bytes as f64 / scale as f64);
        }
    }
    format!("{bytes} B")
}

/// Tells deleted texts of a finished worker from ones that were never recorded.
fn deleted_texts_line(row: &Value) -> Option<String> {
    let deleted = row.get("deletedTexts")?;
    let texts = [
        ("instructionsAtMs", "instructions"),
        ("runRecordAtMs", "run record"),
        ("modelChoiceAtMs", "model choice"),
    ]
    .into_iter()
    .filter_map(|(key, name)| {
        let at = deleted.get(key)?.as_i64()?;
        Some(format!("{name} {}", show_header::utc(at)))
    })
    .collect::<Vec<_>>();
    (!texts.is_empty()).then(|| {
        format!(
            "{} deleted with its chat: {}",
            string(row.get("backgroundTaskId")).unwrap_or("worker"),
            texts.join(", ")
        )
    })
}

/// One line naming the build output core removed from an execution's worktree after the task sat
/// idle, for example `build output removed from bg_1 3h ago: target, node_modules/.cache (free disk
/// space rose by about 4.2 GB meanwhile; a revived task rebuilds it)`.
///
/// The recorded bytes are the volume's free space before and after the removal, so they also count
/// what anything else freed in that moment. The line says so instead of naming a folder's size.
fn render_build_output_line(row: &Map<String, Value>, now_ms: i64) -> Option<String> {
    let removal = row.get("buildOutputRemoved")?.as_object()?;
    let entries = removal
        .get("entries")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| string(entry.get("path")))
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return None;
    }
    let task = string(row.get("backgroundTaskId")).unwrap_or("worktree");
    let when = removal
        .get("removedAt")
        .and_then(Value::as_i64)
        .map(|at| {
            format!(
                " {} ago",
                compact_duration(now_ms.saturating_sub(at) as f64 / 1_000.0)
            )
        })
        .unwrap_or_default();
    let freed = removal.get("bytes").and_then(Value::as_u64).unwrap_or(0);
    Some(format!(
        "build output removed from {task}{when}: {} (free disk space rose by about {} meanwhile; a revived task rebuilds it)",
        entries.join(", "),
        human_bytes(freed)
    ))
}

fn follow_up_failure_line(execution: &Map<String, Value>) -> Option<String> {
    string(execution.get("followUpFailure"))
        .filter(|reason| !reason.is_empty())
        .map(|reason| format!("follow-up not delivered: {reason}"))
}

fn render_scoped_list(value: &Map<String, Value>, now_ms: i64) -> String {
    if value.get("schema_version").and_then(Value::as_u64) == Some(2) {
        return render_list_page(value, now_ms);
    }
    if value.get("campaign").is_some() && value.get("rows").is_some() {
        return show_header::render_campaign_view(value, false, now_ms);
    }
    let empty = Vec::new();
    let items = value
        .get("items")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    let epics = value
        .get("epics")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    let leaves = value
        .get("standaloneLeaves")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    let waiting = value
        .get("waiting_on_you")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    let operator_ask_count = value
        .get("user_asks_pending_operator")
        .and_then(Value::as_f64)
        .map(|count| count.max(0.0).floor() as usize)
        .unwrap_or(0);
    let mut sections = Vec::new();

    if !items.is_empty() {
        let mut lines = vec!["ALL: ITEMS UPDATED IN LAST 24H".to_string()];
        for row in items.iter().filter_map(Value::as_object) {
            let work_item = row
                .get("workItem")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let id = string(work_item.get("id"))
                .map(str::to_string)
                .unwrap_or_else(|| {
                    row.get("workItemId")
                        .map_or_else(|| "?".into(), |v| js_string(Some(v)))
                });
            let mut headings = vec![
                id,
                work_item
                    .get("status")
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
            ];
            if let Some(kind) = string(work_item.get("type")) {
                headings.push(kind.to_string());
            }
            lines.push(format!(
                "{}{}",
                headings.join("  "),
                routing::list_suffix(routing::latest(row))
            ));
            if let Some(status) = row
                .get("newestExecution")
                .and_then(|execution| execution.get("idleStatus"))
                .and_then(Value::as_str)
            {
                lines.push(format!("  {status}"));
            }
            let title = work_item
                .get("title")
                .map_or_else(String::new, |v| js_string(Some(v)));
            lines.push(format!("  {}", truncate_line(&title, 110)));
            if let Some(summary) = unscored_settlement_summary(row.get("settledDelivery")) {
                lines.push(format!("  {}", summary.replace('\n', "\n  ")));
            }
            if let Some(failure) = row
                .get("newestExecution")
                .and_then(Value::as_object)
                .and_then(follow_up_failure_line)
            {
                lines.push(format!("  {failure}"));
            }
            if let Some(executions) = row.get("executions").and_then(Value::as_array) {
                for execution in executions {
                    if let Some(wait) = execution.get("runnerWait").and_then(Value::as_str) {
                        lines.push(format!("  {wait}"));
                    }
                    if let Some(status) = execution.get("pausedStatus").and_then(Value::as_str) {
                        lines.push(format!("  {status}"));
                    }
                    if let Some(flag) = execution
                        .as_object()
                        .and_then(|row| execution_tool_flag(row, now_ms))
                    {
                        lines.push(format!("  {flag}"));
                    }
                }
            }
        }
        sections.push(lines.join("\n"));
    }

    if !epics.is_empty() {
        let mut lines = vec!["EPICS".to_string()];
        for epic in epics.iter().filter_map(Value::as_object) {
            let item = epic.get("item").and_then(Value::as_object);
            let rollup = epic.get("rollup").and_then(Value::as_object);
            let mut headings = vec![
                item.and_then(|item| item.get("id"))
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
                string(epic.get("campaignLabel")).unwrap_or("-").to_string(),
                item.and_then(|item| item.get("status"))
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
            ];
            if let (Some(done), Some(total)) = (
                rollup
                    .and_then(|rollup| rollup.get("done"))
                    .and_then(Value::as_f64),
                rollup
                    .and_then(|rollup| rollup.get("total"))
                    .and_then(Value::as_f64),
            ) {
                headings.push(format!("{}/{} done", js_number(done), js_number(total)));
            }
            if let Some(state) = rollup.and_then(|rollup| string(rollup.get("graphState"))) {
                headings.push(state.to_string());
            }
            lines.push(format!(
                "{}{}",
                headings.join("  "),
                routing::list_suffix(routing::latest(epic))
            ));
            if let Some(status) = epic
                .get("newestExecution")
                .and_then(|execution| execution.get("idleStatus"))
                .and_then(Value::as_str)
            {
                lines.push(format!("  {status}"));
            }
            let title = item
                .and_then(|item| item.get("title"))
                .map_or_else(String::new, |v| js_string(Some(v)));
            lines.push(format!("  {}", truncate_line(&title, 110)));
            if let Some(flag) = routing::latest(epic)
                .and_then(Value::as_object)
                .and_then(|row| execution_tool_flag(row, now_ms))
            {
                lines.push(format!("  {flag}"));
            }
        }
        sections.push(lines.join("\n"));
    }

    if !leaves.is_empty() {
        let mut lines = vec!["STANDALONE LEAVES".to_string()];
        for leaf in leaves.iter().filter_map(Value::as_object) {
            let item = leaf.get("item").and_then(Value::as_object);
            let executions = leaf
                .get("executions")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let execution_ids = executions
                .iter()
                .filter_map(Value::as_object)
                .filter_map(|execution| string(execution.get("backgroundTaskId")))
                .collect::<Vec<_>>();
            let mut headings = vec![
                item.and_then(|item| item.get("id"))
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
                item.and_then(|item| item.get("status"))
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
            ];
            if !execution_ids.is_empty() {
                headings.push(format!("exec {}", execution_ids.join(",")));
            }
            lines.push(format!(
                "{}{}",
                headings.join("  "),
                routing::list_suffix(executions.last())
            ));
            let title = item
                .and_then(|item| item.get("title"))
                .map_or_else(String::new, |v| js_string(Some(v)));
            lines.push(format!("  {}", truncate_line(&title, 110)));
            if let Some(summary) = unscored_settlement_summary(leaf.get("settledDelivery")) {
                lines.push(format!("  {}", summary.replace('\n', "\n  ")));
            }
            for execution in executions.iter().filter_map(Value::as_object) {
                if let Some(flag) = execution_tool_flag(execution, now_ms) {
                    lines.push(format!("  {flag}"));
                }
                if let Some(status) = string(execution.get("idleStatus")) {
                    lines.push(format!("  {status}"));
                }
                if let Some(failure) = follow_up_failure_line(execution) {
                    lines.push(format!("  {failure}"));
                    continue;
                }
                if let Some(status) = string(execution.get("pausedStatus")) {
                    lines.push(format!("  {status}"));
                }
                if let Some(wait) = string(execution.get("projectCapWait")) {
                    lines.push(format!("  {wait}"));
                }
                if let Some(revision) = execution
                    .get("delivery")
                    .and_then(Value::as_object)
                    .and_then(|delivery| string(delivery.get("revisionStatus")))
                {
                    lines.push(format!(
                        "  delivery {}: {revision}",
                        execution
                            .get("backgroundTaskId")
                            .map_or_else(|| "?".into(), |v| js_string(Some(v)))
                    ));
                }
                if let Some(failure) =
                    string(execution.get("failureDetail")).filter(|v| !v.is_empty())
                {
                    lines.push(format!(
                        "  failure {}: {failure}",
                        execution
                            .get("backgroundTaskId")
                            .map_or_else(|| "?".into(), |v| js_string(Some(v)))
                    ));
                }
                if let Some(commits) = execution
                    .get("branchCommits")
                    .and_then(|commits| string(commits.get("summary")))
                {
                    lines.push(format!(
                        "  left behind {}: {commits}",
                        execution
                            .get("backgroundTaskId")
                            .map_or_else(|| "?".into(), |v| js_string(Some(v)))
                    ));
                }
                if let Some(wait) = string(execution.get("runnerWait")) {
                    lines.push(format!("  {wait}"));
                } else if let Some(activity) = render_activity_line(execution, now_ms) {
                    lines.push(format!("  {activity}"));
                }
                if let Some(stall) = render_stall_line(execution, now_ms) {
                    lines.push(format!("  {stall}"));
                }
            }
        }
        sections.push(lines.join("\n"));
    }

    if !waiting.is_empty() {
        let waiting_objects = waiting
            .iter()
            .filter_map(Value::as_object)
            .collect::<Vec<_>>();
        let failures = waiting_objects
            .iter()
            .copied()
            .filter_map(|entry| {
                follow_up_failure_line(entry).map(|failure| {
                    format!(
                        "{} ({}): {failure}",
                        string(entry.get("workItemId")).unwrap_or("?"),
                        string(entry.get("backgroundTaskId")).unwrap_or("?")
                    )
                })
            })
            .collect::<Vec<_>>();
        if !failures.is_empty() {
            sections.push(format!("FOLLOW-UP NOT DELIVERED\n{}", failures.join("\n")));
        }
        let waiting_objects = waiting_objects
            .into_iter()
            .filter(|entry| follow_up_failure_line(entry).is_none())
            .collect::<Vec<_>>();
        let settles = waiting_objects
            .iter()
            .copied()
            .filter(|entry| string(entry.get("kind")) == Some("delivered"))
            .collect::<Vec<_>>();
        let asks = waiting_objects
            .iter()
            .copied()
            .filter(|entry| string(entry.get("kind")) == Some("answer_ask"))
            .collect::<Vec<_>>();
        let others = waiting_objects
            .iter()
            .copied()
            .filter(|entry| !matches!(string(entry.get("kind")), Some("delivered" | "answer_ask")));
        let mut lines = vec!["WAITING ON YOU".to_string()];
        if settles.len() > 5 {
            let mut counts = [0usize; 5];
            for entry in &settles {
                let index = match string(entry.get("delivery")) {
                    Some("unmerged") => 0,
                    Some("error") => 1,
                    Some("merged") => 2,
                    Some("unknown") => 4,
                    Some("none") | Some(_) | None => 3,
                };
                counts[index] += 1;
            }
            lines.push(format!(
                "delivery counts: unmerged {} · error {} · merged {} · none {} · unknown {}",
                counts[0], counts[1], counts[2], counts[3], counts[4]
            ));
        }
        for entry in settles {
            let age = entry
                .get("ageMs")
                .and_then(Value::as_f64)
                .map_or_else(|| "unknown".into(), |age| compact_duration(age / 1_000.0));
            let delivery = string(entry.get("delivery")).unwrap_or("none");
            let detail = match delivery {
                "unmerged" => format!(
                    "unmerged ({} commits ahead of {})",
                    entry
                        .get("commitsAhead")
                        .map_or_else(|| "0".into(), |v| js_string(Some(v))),
                    entry
                        .get("integrationRef")
                        .map_or_else(|| "HEAD".into(), |v| js_string(Some(v)))
                ),
                "error" => format!(
                    "error ({})",
                    entry
                        .get("errorClass")
                        .map_or_else(|| "unknown".into(), |v| js_string(Some(v)))
                ),
                "merged" if entry.get("readyToSettle").and_then(Value::as_bool) == Some(true) => {
                    "merged · ready to settle".to_string()
                }
                value => value.to_string(),
            };
            let branch = string(entry.get("branch"))
                .filter(|value| !value.is_empty())
                .map_or_else(String::new, |value| format!(" · branch {value}"));
            let failure = string(entry.get("errorClass"))
                .filter(|value| !value.is_empty())
                .map_or_else(String::new, |value| {
                    format!(" · execution failure: {value}")
                });
            let unblocks = entry
                .get("unblocks")
                .and_then(Value::as_u64)
                .filter(|count| *count > 0)
                .map_or_else(String::new, |count| {
                    let mut aliases = entry
                        .get("unblocks_aliases")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .take(4)
                        .collect::<Vec<_>>()
                        .join(", ");
                    if count > 4 {
                        aliases.push_str(", …");
                    }
                    let slices = if count == 1 { "slice" } else { "slices" };
                    format!(" · settling unblocks {count} {slices} ({aliases})")
                });
            lines.push(format!(
                "settle {} ({}) · age {age} · delivery: {detail}{branch}{failure}{unblocks}",
                entry
                    .get("workItemId")
                    .map_or_else(|| "?".into(), |v| js_string(Some(v))),
                entry
                    .get("backgroundTaskId")
                    .map_or_else(|| "?".into(), |v| js_string(Some(v)))
            ));
            if let Some(detail) = string(entry.get("deliveryDetail")) {
                lines.push(format!("  {detail}"));
            }
        }
        for entry in asks {
            let id = string(entry.get("promptId")).unwrap_or("?");
            let question = string(entry.get("question")).unwrap_or("");
            lines.push(format!(
                "{id}: \"{}\"",
                truncate_line(question.lines().next().unwrap_or(""), 110)
            ));
        }
        for entry in others {
            if let Some(detail) = string(entry.get("detail")) {
                lines.push(detail.to_string());
                continue;
            }
            let kind = entry
                .get("kind")
                .map_or_else(|| "pending".into(), |v| js_string(Some(v)));
            let id = entry
                .get("workItemId")
                .or_else(|| entry.get("requestID"))
                .map_or_else(|| "?".into(), |v| js_string(Some(v)));
            lines.push(format!("{kind}: {id}"));
        }
        if lines.len() > 1 {
            sections.push(lines.join("\n"));
        }
    }

    if let Some(after) = string(value.get("continuation")) {
        let waiting = if value.get("waitingOnly").and_then(Value::as_bool) == Some(true) {
            ", waiting=true"
        } else {
            ""
        };
        let campaign = string(value.get("campaignID")).map_or_else(String::new, |id| {
            format!(", id={}", serde_json::to_string(id).unwrap())
        });
        sections.push(format!(
            "List cut by Git budget; continue with work(action=\"list\"{waiting}{campaign}, after={})",
            serde_json::to_string(after).unwrap()
        ));
    }

    if operator_ask_count > 0 {
        sections.push(format!(
            "{operator_ask_count} user ask{} pending operator answer, none of them yours to answer",
            if operator_ask_count == 1 { "" } else { "s" }
        ));
    }

    let mut summary = Vec::new();
    if !items.is_empty() {
        summary.push(format!(
            "all: {} item{} updated in last 24h",
            items.len(),
            if items.len() == 1 { "" } else { "s" }
        ));
    }
    if !epics.is_empty() {
        summary.push(format!(
            "{} epic{}",
            epics.len(),
            if epics.len() == 1 { "" } else { "s" }
        ));
    }
    if !leaves.is_empty() {
        summary.push(format!(
            "{} standalone {}",
            leaves.len(),
            if leaves.len() == 1 { "leaf" } else { "leaves" }
        ));
    }
    let failures = waiting
        .iter()
        .filter_map(Value::as_object)
        .filter(|entry| follow_up_failure_line(entry).is_some())
        .count();
    if failures > 0 {
        summary.push(format!("{failures} follow-up not delivered"));
    }
    if waiting.len() > failures {
        summary.push(format!("{} waiting on you", waiting.len() - failures));
    }
    if operator_ask_count > 0 {
        summary.push(format!(
            "{operator_ask_count} pending operator ask{}",
            if operator_ask_count == 1 { "" } else { "s" }
        ));
    }
    if sections.is_empty() {
        return "No work items in scope.".to_string();
    }
    std::iter::once(summary.join(" · "))
        .chain(sections)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn render_list_page(value: &Map<String, Value>, now_ms: i64) -> String {
    let mut lines = Vec::new();
    for entry in value
        .get("entries")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(entry) = entry.as_object() else {
            continue;
        };
        if let Some(failure) = follow_up_failure_line(entry) {
            lines.push(format!(
                "{} ({}): {failure}{}{}",
                string(entry.get("id")).unwrap_or("?"),
                string(entry.get("executionId")).unwrap_or("?"),
                pause_marker(entry)
                    .map(|marker| format!(" · {marker}"))
                    .unwrap_or_default(),
                string(entry.get("kind"))
                    .map(|kind| format!(" · {kind}"))
                    .unwrap_or_default()
            ));
        } else if string(entry.get("status")) == Some("delivered") {
            let mut line = render_page_delivery_line(entry, now_ms);
            if let Some(marker) = pause_marker(entry) {
                line.push_str(&format!(" · {marker}"));
            }
            lines.push(line);
        } else if string(entry.get("status")) == Some("answer_ask") {
            lines.push(format!(
                "{}{}: \"{}\"",
                string(entry.get("promptId")).unwrap_or("?"),
                pause_marker(entry)
                    .map(|marker| format!(" · {marker}"))
                    .unwrap_or_default(),
                truncate_line(string(entry.get("title")).unwrap_or(""), 110)
            ));
        } else {
            let stalled = owned_stall_label(entry);
            let mut line = ["id", "status", "pause", "type", "executionId", "title"]
                .into_iter()
                .filter_map(|field| {
                    if field == "status" {
                        string(entry.get("pausedStatus"))
                            .or(stalled.as_deref())
                            .or_else(|| string(entry.get(field)))
                    } else if field == "pause" {
                        pause_marker(entry)
                    } else {
                        string(entry.get(field))
                    }
                })
                .collect::<Vec<_>>()
                .join(" · ");
            if let Some(reason) = string(entry.get("errorClass")) {
                line.push_str(&format!(" · execution failure: {reason}"));
            }
            lines.push(line);
        }
    }
    let shown = value
        .get("entries")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let remaining = value.get("remaining").and_then(Value::as_u64).unwrap_or(0);
    let open_asks = value
        .get("user_asks_pending_operator")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let campaigns = render_campaigns_in_review(value.get("campaignsInReview"));
    let sidekicks = render_recent_sidekicks(value.get("recentSidekicks"));
    let mut footer = match (shown, remaining) {
        (0, 0) if campaigns.is_some() => String::new(),
        (0, 0) => "Nothing to list.".to_owned(),
        (_, 0) => format!("{shown} shown."),
        _ => format!("{shown} shown, {remaining} more."),
    };
    if open_asks > 0 {
        if !footer.is_empty() {
            footer.push(' ');
        }
        footer.push_str(&format!(
            "{open_asks} of your questions to the user are still unanswered."
        ));
    }
    if shown > 0 || remaining > 0 || open_asks > 0 || (campaigns.is_none() && sidekicks.is_none()) {
        lines.push(footer);
    }
    for section in campaigns.into_iter().chain(sidekicks) {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        lines.push(section);
    }
    if let Some(after) = value.get("continuation").and_then(Value::as_str) {
        let mut next = value.get("filters").cloned().unwrap_or(json!({}));
        if let Some(filters) = next.as_object_mut() {
            filters.retain(|_, value| !value.is_null());
        }
        next["action"] = json!("list");
        next["after"] = json!(after);
        lines.push(format!("Next page: work({next})"));
    }
    lines.join("\n")
}

fn pause_marker(entry: &Map<String, Value>) -> Option<&'static str> {
    entry
        .get("pause")
        .and_then(Value::as_object)
        .map(|_| "paused")
}

fn render_campaigns_in_review(section: Option<&Value>) -> Option<String> {
    let section = section?;
    let rows = section["rows"].as_array().filter(|rows| !rows.is_empty())?;
    let mut lines = vec![
        "Your spec campaigns that have no work items yet, newest first. Read one with work(action=\"show\", id=\"ct_…\"):".to_owned(),
    ];
    for row in rows {
        let started_at = list_started_at(row);
        let id = row["id"].as_str().unwrap_or_default();
        let state = row["state"].as_str().unwrap_or_default();
        let title = row["title"].as_str().unwrap_or_default();
        let mut line = format!("{started_at} · {id} · {state} · {title}");
        if let Some(waits_for) = row["waitsFor"].as_str() {
            line.push_str(" · ");
            line.push_str(&truncate_line(waits_for, 200));
        }
        lines.push(line);
    }
    if section["hasMore"] == true {
        lines.push("Older campaigns aren't shown.".to_owned());
    }
    Some(lines.join("\n"))
}

fn list_started_at(row: &Value) -> String {
    row["startedAt"]
        .as_i64()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|instant| instant.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

fn render_recent_sidekicks(section: Option<&Value>) -> Option<String> {
    let section = section?;
    let rows = section["rows"].as_array().filter(|rows| !rows.is_empty())?;
    let mut lines = vec![
        "Your sidekick requests from the last 24 hours, newest first. If a reply was lost, read its answer file, or pass its handle to work show or work wait:".to_owned(),
    ];
    for row in rows {
        let title = row["title"].as_str().unwrap_or_default();
        let state = row["state"].as_str().unwrap_or_default();
        let started_at = list_started_at(row);
        let destination = row["handle"]
            .as_str()
            .or_else(|| row["answerPath"].as_str())
            .unwrap_or("no answer recorded");
        lines.push(format!("{started_at} · {state} · {title} · {destination}"));
    }
    if section["hasMore"] == true {
        lines.push("Older requests from the last 24 hours aren't shown.".to_owned());
    }
    Some(lines.join("\n"))
}

fn render_page_delivery_line(entry: &Map<String, Value>, now_ms: i64) -> String {
    let age = entry.get("terminalAt").and_then(Value::as_i64).map_or_else(
        || "unknown".into(),
        |terminal| compact_duration(now_ms.saturating_sub(terminal).max(0) as f64 / 1_000.0),
    );
    let delivery = string(entry.get("delivery")).unwrap_or("none");
    let detail = match delivery {
        "unmerged" => format!(
            "unmerged ({} commits ahead of {})",
            entry
                .get("commitsAhead")
                .map_or_else(|| "0".into(), |value| js_string(Some(value))),
            string(entry.get("integrationRef")).unwrap_or("HEAD")
        ),
        "error" => format!(
            "error ({})",
            string(entry.get("errorClass")).unwrap_or("unknown")
        ),
        "merged"
            if entry.get("readyToSettle").and_then(Value::as_bool) == Some(true)
                && entry.get("launchBaseComparison").and_then(Value::as_bool) == Some(true) =>
        {
            let reference = string(entry.get("integrationRef")).unwrap_or("HEAD");
            format!("merged into {reference} · ready to settle with merged_ref \"{reference}\"")
        }
        "merged" if entry.get("readyToSettle").and_then(Value::as_bool) == Some(true) => {
            "merged · ready to settle".into()
        }
        other => other.to_owned(),
    };
    let mut line = format!(
        "settle {} ({}) · age {age} · delivery: {detail}",
        string(entry.get("id")).unwrap_or("?"),
        string(entry.get("executionId")).unwrap_or("?")
    );
    if let Some(kind) = string(entry.get("kind")) {
        line.push_str(&format!(" · {kind}"));
    }
    if let Some(branch) = string(entry.get("branch")).filter(|branch| !branch.is_empty()) {
        line.push_str(&format!(" · branch {branch}"));
    }
    if let Some(reason) = string(entry.get("errorClass")).filter(|reason| !reason.is_empty()) {
        line.push_str(&format!(" · execution failure: {reason}"));
    }
    if let Some(count) = entry
        .get("unblocks")
        .and_then(Value::as_u64)
        .filter(|count| *count > 0)
    {
        let mut aliases = entry
            .get("unblocksAliases")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .take(4)
            .collect::<Vec<_>>()
            .join(", ");
        if count > 4 {
            aliases.push_str(", …");
        }
        let slices = if count == 1 { "slice" } else { "slices" };
        line.push_str(&format!(
            " · settling unblocks {count} {slices} ({aliases})"
        ));
    }
    if let Some(detail) = string(entry.get("deliveryDetail")) {
        line.push_str(&format!(" · {detail}"));
    }
    line
}

#[cfg(test)]
mod list_page_budget_tests {
    use super::*;

    #[tokio::test]
    async fn a_claims_page_that_ran_out_of_time_says_so() {
        let mut input = json!({
            "value": {
                "item": {"id":"wi_example"},
                "executions": [{"backgroundTaskId":"bg_example","state":"completed"}],
                "omitted": ["delivery package exceeded 10s"],
            },
            "delivery": "full", "offset": 175, "now_ms": 0,
        });
        let read = |_| async { Err("not asked".to_owned()) };
        let rendered = render_show_with_transcript(&input, read).await.unwrap();
        assert_eq!(
            rendered["rendered_text"],
            "The worker's claims couldn't be read: delivery package exceeded 10s. Make the same call again."
        );
        input["value"]["deliveryReview"] = json!("the claims");
        let rendered = render_show_with_transcript(&input, read).await.unwrap();
        assert_eq!(rendered["rendered_text"], "the claims");
    }

    #[test]
    fn work_list_campaign_section_renders_between_items_and_sidekicks_with_shortened_wait() {
        let mut value = json!({
            "entries": [{"id":"wi_example","status":"running","title":"A worker"}],
            "campaignsInReview": {"rows": [{
                "id":"ct_example", "startedAt": 1_767_225_600_999_i64, "state":"waiting for you",
                "title":"Spec review", "waitsFor":"z".repeat(201),
            }], "hasMore": true},
            "recentSidekicks": {"rows": [{
                "startedAt": 1_767_225_600_000_i64, "state":"running", "title":"Research", "handle":"sk_example",
            }]},
        });
        let rendered = render_list_page(value.as_object().unwrap(), 0);
        let (items, sections) = rendered.split_once("\n\n").unwrap();
        let (campaigns, sidekicks) = sections.split_once("\n\n").unwrap();
        assert_eq!(items, "wi_example · running · A worker\n1 shown.");
        assert_eq!(
            campaigns.lines().nth(1).unwrap(),
            format!(
                "2026-01-01T00:00:00Z · ct_example · waiting for you · Spec review · {}…",
                "z".repeat(199)
            )
        );
        assert_eq!(
            campaigns.lines().last(),
            Some("Older campaigns aren't shown.")
        );
        assert!(sidekicks.contains(" · Research · sk_example"));

        value["entries"] = json!([]);
        value["user_asks_pending_operator"] = json!(2);
        let rendered = render_list_page(value.as_object().unwrap(), 0);
        assert!(rendered.starts_with("2 of your questions to the user are still unanswered.\n\n"));
        assert!(!rendered.contains("Nothing to list."));
    }

    #[test]
    fn fifty_list_rows_with_maximum_escaped_fields_fit_the_model_budget() {
        for (field, title, alias) in [
            ("\\\"".repeat(64), "\\\"".repeat(55), "\\\"".repeat(32)),
            (
                "\u{10ffff}".repeat(32),
                "\u{10ffff}".repeat(110),
                "\u{10ffff}".repeat(16),
            ),
        ] {
            for status in [
                "running",
                "answer_ask",
                "delivered",
                "follow_up_not_delivered",
            ] {
                for delivery in ["unmerged", "merged", "unknown", "none", "error"] {
                    let entries = (0..50)
                    .map(|_| {
                        json!({
                            "id":field,"executionId":field,"requestId":field,"promptId":field,
                            "status":status,"type":"task","title":title,"terminalAt":i64::MIN,
                            "delivery":delivery,"readyToSettle":delivery=="merged","commitsAhead":u64::MAX,
                            "integrationRef":field,"branch":field,"errorClass":field,
                            "unblocks":u64::MAX,"unblocksAliases":[alias,alias,alias,alias],
                            "deliveryDetail":field,"followUpFailure":if status=="follow_up_not_delivered" {json!(field)} else {Value::Null},
                        })
                    })
                    .collect::<Vec<_>>();
                    let value = json!({"schema_version":2,"entries":entries,"remaining":u64::MAX,
                    "continuation":"wl1:0123456789abcdef:1:9223372036854775807:9223372036854775807:n",
                    "filters":{"id":field,"waiting":true},"user_asks_pending_operator":u64::MAX});
                    let encoded = serde_json::to_string(&value).unwrap();
                    let decoded: Value = serde_json::from_str(&encoded).unwrap();
                    let text = render_list_page(decoded.as_object().unwrap(), i64::MAX);
                    let model_result = json!({"content":[{"type":"text","text":text}]});
                    assert!(
                        crate::tool_result_pages::model_visible_bytes(&model_result) < 64 * 1024,
                        "{status}: {} model-visible bytes",
                        text.len()
                    );
                    assert_eq!(text.lines().count(), 52);
                    let first = text.lines().next().unwrap();
                    match status {
                        "delivered" => {
                            for fact in [
                                "settle ",
                                " · age ",
                                " · delivery: ",
                                " · branch ",
                                " · execution failure: ",
                                " · settling unblocks 18446744073709551615 slices (",
                                ", …)",
                            ] {
                                assert!(first.contains(fact), "missing {fact}: {first}");
                            }
                            assert!(first.ends_with(&field));
                            if delivery == "merged" {
                                assert!(first.contains("merged · ready to settle"));
                            }
                            if delivery == "unmerged" {
                                assert!(first.contains("18446744073709551615 commits ahead of"));
                            }
                        }
                        "answer_ask" => assert_eq!(
                            first,
                            format!("{field}: \"{}\"", truncate_line(&title, 110))
                        ),
                        "follow_up_not_delivered" => assert_eq!(
                            first,
                            format!("{field} ({field}): follow-up not delivered: {field}")
                        ),
                        _ => assert!(first.contains(status)),
                    }
                }
            }
        }
    }
}

fn js_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

fn unscored_settlement_summary(view: Option<&Value>) -> Option<String> {
    let view = view.filter(|view| view.get("unscored").and_then(Value::as_bool) == Some(true))?;
    let mut lines = vec!["settled unscored".to_string()];
    if let Some(notes) = view
        .get("notes")
        .and_then(Value::as_str)
        .filter(|notes| !notes.trim().is_empty())
    {
        lines.extend(notes.lines().map(|line| format!("notes: {line}")));
    }
    Some(lines.join("\n"))
}

fn evidence_field<'a>(evidence: &'a Map<String, Value>, names: &[&str]) -> &'a str {
    names
        .iter()
        .find_map(|name| string(evidence.get(*name)))
        .map(str::trim)
        .unwrap_or("")
}

fn render_mutation_evidence(
    value: &Value,
    summary_suffix: Option<&str>,
    evidence_summary: Option<MutationEvidenceSummary>,
) -> Option<String> {
    let entries = value.as_array()?;
    if entries.is_empty() {
        return None;
    }
    if let Some(summary_suffix) = summary_suffix {
        let MutationEvidenceSummary {
            controls,
            reddened,
            unverified,
        } = evidence_summary.unwrap_or_else(|| MutationEvidenceSummary::without_checkout(entries));
        let unverified = if unverified == 0 {
            String::new()
        } else {
            format!("; {unverified} claimed but not verified")
        };
        return Some(format!(
            "EVIDENCE: {controls} controls; {reddened} reddened{unverified} · {summary_suffix}"
        ));
    }
    let mut lines = vec!["EVIDENCE".to_string()];
    for (index, entry) in entries.iter().enumerate() {
        let empty = Map::new();
        let evidence = entry.as_object().unwrap_or(&empty);
        let control = evidence_field(evidence, &["control"]);
        let expected_red = evidence_field(evidence, &["expected_red", "expectedRed"]);
        let captured = evidence_field(evidence, &["captured_output", "capturedOutput"]);
        let applied = evidence_field(evidence, &["applied_evidence", "appliedEvidence"]);
        let outcome = evidence_field(evidence, &["outcome"]);
        lines.extend([
            format!(
                "{}. control: {}",
                index + 1,
                if control.is_empty() { "-" } else { control }
            ),
            format!(
                "   expected_red: {}",
                if expected_red.is_empty() {
                    "-"
                } else {
                    expected_red
                }
            ),
            if captured.is_empty() {
                "   captured_output: CLAIMED, NO OUTPUT CAPTURED".to_string()
            } else {
                format!("   captured_output: {captured}")
            },
            if applied.is_empty() {
                "   applied_evidence: -".to_string()
            } else {
                format!("   applied_evidence: {applied}")
            },
            format!(
                "   outcome: {}",
                if outcome.is_empty() {
                    "UNSTATED OUTCOME"
                } else {
                    outcome
                }
            ),
        ]);
    }
    Some(lines.join("\n"))
}

fn is_terminal_evidence_delivery(value: &Value) -> bool {
    let item = value.get("item").unwrap_or(value);
    if value.get("settledDelivery").is_some_and(Value::is_object)
        || item
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| matches!(status, "done" | "settled" | "rejected" | "discarded"))
    {
        return true;
    }

    value
        .get("executions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|execution| {
            let disposition = execution
                .pointer("/deliveryDisposition/observation/disposition")
                .and_then(Value::as_str);
            execution
                .get("state")
                .and_then(Value::as_str)
                .is_some_and(show_header::terminal)
                && matches!(
                    disposition,
                    Some("reject" | "rejected" | "discard" | "discarded")
                )
        })
}

fn mutation_evidence_summary_suffix(
    value: &Value,
    delivery_mode: Option<&str>,
) -> Option<&'static str> {
    if is_terminal_evidence_delivery(value) {
        Some("delivery=\"full\" shows full evidence.")
    } else {
        match delivery_mode {
            Some("full") => Some("full controls under WORKER CLAIMS"),
            Some("files") => Some("delivery=\"full\" shows full evidence."),
            _ => None,
        }
    }
}

#[cfg(test)]
fn render_work_show(value: &Value, now_ms: i64) -> String {
    render_work_show_selected(value, now_ms, None, None, None)
}

#[cfg(test)]
fn render_work_show_with_delivery(
    value: &Value,
    now_ms: i64,
    delivery_mode: Option<&str>,
) -> String {
    render_work_show_selected(value, now_ms, delivery_mode, None, None)
}

/// The answer when not even the item could be read. A row of "unknown" would read
/// as if the work were lost, and an agent might start it again.
fn unread_item(value: &Value) -> Option<String> {
    let id = string(value.get("requestedId")).filter(|_| value.get("item").is_none())?;
    let reason = value.pointer("/omitted/0").and_then(Value::as_str)?;
    Some(format!(
        "{id} couldn't be read just now ({reason}). That says nothing about the work itself: nothing is lost and nothing needs to be started again. Call work(show) again in a few seconds."
    ))
}

fn render_work_show_selected(
    value: &Value,
    now_ms: i64,
    delivery_mode: Option<&str>,
    evidence_summary: Option<MutationEvidenceSummary>,
    review_start: Option<&std::sync::OnceLock<usize>>,
) -> String {
    if let Some(campaign) = value
        .as_object()
        .filter(|value| value.contains_key("campaign") && value.contains_key("rows"))
    {
        return show_header::render_campaign_view(campaign, true, now_ms);
    }
    if let Some(unread) = unread_item(value) {
        return unread;
    }
    let mut sections = show_header::pending_ask_sections(value);
    if let Some(notice) = string(value.get("degradedNotice")).filter(|notice| !notice.is_empty()) {
        sections.push(notice.to_string());
    }
    sections.push(show_header::render(
        value,
        now_ms,
        matches!(delivery_mode, Some("files" | "full")),
    ));
    if let Some(corrections) = value
        .get("stampCorrections")
        .and_then(Value::as_array)
        .filter(|rows| !rows.is_empty())
    {
        let mut history = String::from("Settlement corrections");
        for correction in corrections {
            history.push_str(&format!(
                "\n  {} -> {} by {} at {}: {}{}",
                if correction.get("oldIntegrated").and_then(Value::as_bool) == Some(false) {
                    "accepted without integration"
                } else {
                    string(correction.get("oldRef")).unwrap_or("unknown")
                },
                string(correction.get("newRef")).unwrap_or("accepted without integration"),
                string(correction.get("correctedBy")).unwrap_or("unknown"),
                correction["restampedAt"],
                string(correction.get("reason")).unwrap_or(""),
                correction
                    .get("mergedWithChanges")
                    .map(|paths| format!("; merged_with_changes: {paths}"))
                    .unwrap_or_default(),
            ));
        }
        sections.push(history);
    }
    if let Some(corrections) = value
        .get("scoreCorrections")
        .and_then(Value::as_array)
        .filter(|rows| !rows.is_empty())
    {
        let original = &corrections[0]["oldScore"];
        let current = &corrections.last().unwrap()["newScore"];
        let mut history = format!("Score corrections: current {current}, original {original}");
        if let Some(notes) = value
            .pointer("/settledDelivery/notes")
            .and_then(Value::as_str)
        {
            history.push_str(&format!("\nOriginal review notes: {notes}"));
        }
        for correction in corrections {
            history.push_str(&format!(
                "\n  {} -> {} by {} at {}: {}",
                correction["oldScore"],
                correction["newScore"],
                string(correction.get("correctedBy")).unwrap_or("unknown"),
                correction["correctedAt"],
                string(correction.get("reason")).unwrap_or("")
            ));
        }
        sections.push(history);
    }
    if let Some(evidence) = value
        .get("delivery")
        .and_then(|delivery| {
            delivery
                .get("mutationEvidence")
                .or_else(|| delivery.get("mutation_evidence"))
        })
        .and_then(|evidence| {
            render_mutation_evidence(
                evidence,
                mutation_evidence_summary_suffix(value, delivery_mode),
                evidence_summary,
            )
        })
    {
        sections.push(evidence);
    }
    sections.extend(
        value
            .get("executions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .filter_map(|row| render_build_output_line(row, now_ms)),
    );
    for row in value
        .get("executions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(line) = deleted_texts_line(row) {
            sections.push(line);
        }
        if let Some(paths) = row
            .get("allow_paths")
            .and_then(Value::as_array)
            .filter(|paths| !paths.is_empty())
        {
            sections.push(format!(
                "{} allow_paths: {}",
                string(row.get("backgroundTaskId")).unwrap_or("worker"),
                Value::Array(paths.clone())
            ));
        }
        for notice in row
            .get("buildOutputSeed")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            sections.push(format!(
                "{}: {notice}",
                string(row.get("backgroundTaskId")).unwrap_or("worker")
            ));
        }
        if let Some(record) = string(row.get("prepareBuildFailure")) {
            sections.push(format!(
                "{}: {record}",
                string(row.get("backgroundTaskId")).unwrap_or("worker")
            ));
        }
    }
    if let Some(hold) = value
        .get("worktreeReclaim")
        .filter(|hold| hold["outcome"] == "held")
    {
        sections.push(crate::internal_docs::render_reclaim_hold(hold));
    }
    if string(value.get("deliveryReview")).is_some()
        && string(value.get("deliveryInventory")).is_some()
    {
        if let Some(location) = string(value.get("deliveryLocation")) {
            sections.push(location.to_string());
        }
    }
    if let Some(candidates) = value
        .get("deliveryCandidates")
        .and_then(Value::as_array)
        .filter(|ids| !ids.is_empty())
    {
        sections.push(format!(
            "Several executions delivered: {}. Name one with work(show, id=<execution id>) to review its delivery, then settle that execution.",
            candidates.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
        ));
    }
    if let Some(review) = string(value.get("deliveryReview"))
        .or_else(|| string(value.get("deliveryInventory")))
        .filter(|review| !review.is_empty())
    {
        if let Some(start) = review_start {
            let _ = start.set(
                sections
                    .iter()
                    .filter(|section| !section.is_empty())
                    .map(|section| section.len() + 1)
                    .sum(),
            );
        }
        sections.push(review.to_string());
    }
    if let Some(omitted) = value.get("omitted").and_then(Value::as_array) {
        sections.extend(
            omitted
                .iter()
                .filter_map(Value::as_str)
                .map(|reason| format!("show partial: {reason}")),
        );
    }
    let mut rendered = sections
        .into_iter()
        .filter(|section| !section.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if let Some(base) = value.pointer("/dispatchCheck/base").and_then(Value::as_str) {
        let state = if value
            .pointer("/dispatchCheck/offending")
            .is_some_and(|v| !v.is_null())
        {
            "drift recorded"
        } else {
            "passed"
        };
        rendered.push_str(&format!("\nslice checked base: {base} ({state})"));
    }
    rendered
}

#[cfg(test)]
mod mutation_evidence_tests {
    use super::{dispatch, render_work_show, OP_RENDER_SHOW};
    use serde_json::{json, Value};

    #[test]
    fn work_show_does_not_render_the_recorded_declaration_source() {
        for source in ["submit_tool", "text"] {
            let value = json!({"item":{"workItemId":"wi_declaration","state":"done"}, "executions":[], "delivery":{"declarationSource":source}});
            let rendered = render_work_show(&value, 0);
            assert!(!rendered.contains("declaration source:"), "{rendered}");
        }
        assert!(!render_work_show(&json!({}), 0).contains("declaration source:"));
    }

    fn show(value: Value, delivery: Option<&str>) -> String {
        let mut request = json!({"value": value, "now_ms": 0});
        if let Some(delivery) = delivery {
            request["delivery"] = json!(delivery);
        }
        dispatch(OP_RENDER_SHOW, &request).unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn work_show_omits_unreported_mutation_evidence() {
        for delivery in [
            json!({}),
            json!({"mutationEvidence": []}),
            json!({"mutation_evidence": []}),
        ] {
            for mode in [None, Some("full"), Some("files")] {
                for settled in [false, true] {
                    let mut value = json!({
                        "item": {"id": "wi_no_evidence", "title": "No proofs", "status": "done"},
                        "executions": [], "delivery": delivery,
                    });
                    if settled {
                        value["settledDelivery"] = json!({});
                    }
                    let rendered = show(value, mode);
                    assert!(!rendered.contains("EVIDENCE"), "{rendered}");
                    assert!(!rendered.contains("mutation evidence"), "{rendered}");
                }
            }
        }
    }

    fn evidence_delivery() -> Value {
        json!({
            "mutationEvidence": [
                {
                    "control": "changed one character",
                    "expected_red": "byte_pin",
                    "captured_output": "test byte_pin ... FAILED",
                    "applied_evidence": "src/a.rs | 1 + then empty",
                    "outcome": "reddened"
                },
                {
                    "control": "removed the assertion",
                    "expected_red": "assertion_contract",
                    "captured_output": "no failure captured",
                    "applied_evidence": "src/b.rs | 1 -",
                    "outcome": "undefended"
                }
            ]
        })
    }

    fn settled_value() -> Value {
        json!({
            "item": {"id": "wi_settled", "title": "Settled", "status": "done"},
            "settledDelivery": {},
            "delivery": evidence_delivery(),
            "executions": []
        })
    }

    fn worker_claims_package() -> String {
        concat!(
            "[1 VERIFICATION CODE]\n  src/verify.rs: verified implementation\n\n",
            "[4 WORKER CLAIMS]  (unverified until reconciled against 1-3)\n",
            "  mutation_evidence[1]: control: changed one character · expected_red: byte_pin\n",
            "  mutation_evidence[2]: control: removed the assertion · expected_red: assertion_contract"
        )
        .to_string()
    }

    #[test]
    fn settled_work_show_summarizes_evidence_without_delivery_selection() {
        let rendered = show(settled_value(), None);
        assert!(
            rendered.contains(
                "EVIDENCE: 2 controls; 1 reddened · delivery=\"full\" shows full evidence."
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains("1. control: changed one character"),
            "{rendered}"
        );
        assert!(!rendered.contains("captured_output:"), "{rendered}");
    }

    #[test]
    fn work_show_separates_unverified_reddening_claims_without_checkout() {
        let mut value = settled_value();
        value["delivery"]["mutationEvidence"][1]["outcome"] = json!("reddened");
        value["delivery"]["mutationEvidence"][1]["captured_output"] =
            json!("test unrelated ... FAILED");
        for (settled, mode) in [(true, None), (false, Some("files"))] {
            if !settled {
                value["item"]["status"] = json!("in_progress");
                value.as_object_mut().unwrap().remove("settledDelivery");
            }
            let rendered = show(value.clone(), mode);
            assert!(
                rendered.contains("EVIDENCE: 2 controls; 1 reddened; 1 claimed but not verified · delivery=\"full\" shows full evidence."),
                "{rendered}"
            );
        }
    }

    #[test]
    fn settled_work_show_keeps_count_summary_for_full_and_files_delivery() {
        for delivery in ["full", "files"] {
            let mut settled = settled_value();
            settled["deliveryReview"] = if delivery == "full" {
                json!(worker_claims_package())
            } else {
                json!("[1 VERIFICATION CODE]\nfile list only")
            };
            let rendered = show(settled.clone(), Some(delivery));
            assert!(
                rendered.contains(
                    "EVIDENCE: 2 controls; 1 reddened · delivery=\"full\" shows full evidence."
                ),
                "delivery={delivery}: {rendered}"
            );
            assert!(
                !rendered.contains("1. control: changed one character"),
                "{rendered}"
            );
            if delivery == "full" {
                assert_eq!(
                    rendered.matches("changed one character").count(),
                    1,
                    "{rendered}"
                );
                assert_eq!(
                    rendered.matches("removed the assertion").count(),
                    1,
                    "{rendered}"
                );
            } else {
                assert!(!rendered.contains("changed one character"), "{rendered}");
                assert!(!rendered.contains("removed the assertion"), "{rendered}");
            }
        }
    }

    #[test]
    fn unsettled_full_work_show_renders_each_control_once_in_worker_claims() {
        let mut value = settled_value();
        value["item"]["status"] = json!("in_progress");
        value.as_object_mut().unwrap().remove("settledDelivery");
        value["executions"] = json!([{"backgroundTaskId":"bg_1", "state":"running"}]);
        value["deliveryReview"] = json!(worker_claims_package());

        let rendered = show(value, Some("full"));
        assert!(
            rendered
                .contains("EVIDENCE: 2 controls; 1 reddened · full controls under WORKER CLAIMS"),
            "{rendered}"
        );
        assert!(
            rendered.contains("[4 WORKER CLAIMS]  (unverified until reconciled against 1-3)"),
            "{rendered}"
        );
        assert_eq!(
            rendered.matches("changed one character").count(),
            1,
            "{rendered}"
        );
        assert_eq!(
            rendered.matches("removed the assertion").count(),
            1,
            "{rendered}"
        );
        let verification = rendered.find("[1 VERIFICATION CODE]").unwrap();
        let claims = rendered.find("[4 WORKER CLAIMS]").unwrap();
        assert!(verification < claims, "{rendered}");
    }

    #[test]
    fn unsettled_files_work_show_points_to_full_evidence_without_rendering_claims() {
        let mut value = settled_value();
        value["item"]["status"] = json!("in_progress");
        value.as_object_mut().unwrap().remove("settledDelivery");
        value["executions"] = json!([{"backgroundTaskId":"bg_1", "state":"running"}]);
        value["deliveryReview"] = json!("[1 VERIFICATION CODE]\nfile list only");

        let rendered = show(value, Some("files"));
        assert!(
            rendered.contains(
                "EVIDENCE: 2 controls; 1 reddened · delivery=\"full\" shows full evidence."
            ),
            "{rendered}"
        );
        assert!(!rendered.contains("changed one character"), "{rendered}");
        assert!(!rendered.contains("mutation_evidence["), "{rendered}");
    }

    #[test]
    fn unsettled_work_show_keeps_full_evidence_without_delivery_selection() {
        let mut value = settled_value();
        value["item"]["status"] = json!("in_progress");
        value.as_object_mut().unwrap().remove("settledDelivery");
        value["executions"] = json!([{"backgroundTaskId":"bg_1", "state":"running"}]);
        let rendered = show(value, None);
        assert!(
            rendered.contains("1. control: changed one character"),
            "{rendered}"
        );
        assert!(
            rendered.contains("captured_output: test byte_pin ... FAILED"),
            "{rendered}"
        );
        assert!(!rendered.contains("EVIDENCE: 2 controls"), "{rendered}");
    }

    #[test]
    fn work_show_says_which_texts_were_deleted_and_when() {
        let value = |deleted: Value| {
            json!({
                "item": {"id": "wi_old", "status": "done"},
                "executions": [{
                    "backgroundTaskId": "bg_old",
                    "state": "completed",
                    "deletedTexts": deleted
                }]
            })
        };
        let rendered = show(
            value(json!({"instructionsAtMs": 0, "runRecordAtMs": 1000, "modelChoiceAtMs": null})),
            None,
        );
        let line = rendered
            .lines()
            .find(|line| line.contains("deleted with its chat"))
            .unwrap_or_else(|| panic!("{rendered}"));
        assert!(line.starts_with("bg_old "), "{line}");
        assert!(line.contains("instructions 1970-01-01T00:00:00Z"), "{line}");
        assert!(line.contains("run record 1970-01-01T00:00:01Z"), "{line}");
        assert!(!line.contains("model"), "{line}");
        assert!(!show(value(Value::Null), None).contains("deleted with its chat"));
    }

    #[test]
    fn rejected_and_discarded_work_show_summarizes_terminal_evidence() {
        for disposition in ["reject", "discard"] {
            let value = json!({
                "item": {"id": "wi_closed", "status": "open"},
                "delivery": evidence_delivery(),
                "executions": [{
                    "backgroundTaskId": "bg_closed",
                    "state": "completed",
                    "deliveryDisposition": {"observation": {"disposition": disposition}}
                }]
            });
            let rendered = show(value, None);
            assert!(
                rendered.contains("EVIDENCE: 2 controls; 1 reddened"),
                "{rendered}"
            );
        }
    }
}

fn format_scalar(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "-".to_string(),
        Some(Value::Object(_)) | Some(Value::Array(_)) => {
            serde_json::to_string(value.unwrap()).expect("JSON values serialize")
        }
        Some(value) => js_string(Some(value)),
    }
}

/// A nested value written on one line for a table cell: object fields as
/// `key value` pairs separated by `; `, lists joined with `, `.
fn inline_readable(value: &Value) -> String {
    match value {
        Value::Object(object) if object.is_empty() => "none".to_string(),
        Value::Object(object) => object
            .iter()
            .map(|(key, entry)| match entry {
                Value::Object(_) | Value::Array(_) => format!("{key} ({})", inline_readable(entry)),
                scalar => format!("{key} {}", readable_scalar(scalar)),
            })
            .collect::<Vec<_>>()
            .join("; "),
        Value::Array(values) if values.is_empty() => "none".to_string(),
        Value::Array(values) => values
            .iter()
            .map(inline_readable)
            .collect::<Vec<_>>()
            .join(", "),
        scalar => readable_scalar(scalar),
    }
}

fn render_records_as(values: &[Value], label: &str, nested: Nested) -> String {
    let records = values
        .iter()
        .filter_map(Value::as_object)
        .collect::<Vec<_>>();
    if records.is_empty() {
        return if values.is_empty() {
            format!("No {label}.")
        } else {
            values
                .iter()
                .map(|value| js_string(Some(value)))
                .collect::<Vec<_>>()
                .join("\n")
        };
    }
    const PREFERRED: &[&str] = &[
        "id",
        "type",
        "status",
        "ready",
        "title",
        "description",
        "state",
        "execution_state",
        "sessionId",
        "backgroundTaskId",
    ];
    let mut keys = PREFERRED
        .iter()
        .copied()
        .filter(|key| records.iter().any(|record| record.contains_key(*key)))
        .collect::<Vec<_>>();
    for key in records[0].keys().map(String::as_str) {
        if !keys.contains(&key)
            && records.iter().any(|record| record.contains_key(key))
            && keys.len() < 8
        {
            keys.push(key);
        }
    }
    let mut lines = vec![keys.join("\t")];
    lines.extend(records.iter().map(|record| {
        keys.iter()
            .map(|key| match (nested, record.get(*key)) {
                (Nested::Readable, Some(value)) if value.is_object() || value.is_array() => {
                    inline_readable(value)
                }
                (_, value) => format_scalar(value),
            })
            .collect::<Vec<_>>()
            .join("\t")
    }));
    lines.join("\n")
}

fn supported_schema_version(value: &Value) -> bool {
    matches!(value, Value::Number(number) if number.as_i64() == Some(1))
        || matches!(value, Value::String(version) if matches!(version.as_str(), "1" | "1.0" | "DeliveryV1" | "WakeV1"))
}

/// How a nested object or list under a top-level key is written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Nested {
    /// One inline JSON cell, as `work show` has always printed it. `work show`
    /// keeps this until its own redesign replaces the view.
    Json,
    /// Readable `key: value` text: mutation replies (settle, restamp, discard,
    /// cancel, close) are read by an agent and never show serialized JSON.
    Readable,
}

/// The reply text of a work mutation (`work.render_value`).
fn render_action_value(value: &Value, label: &str) -> String {
    let display = (label == "settled")
        .then(|| settle_reply::display_value(value))
        .flatten();
    let shortened = settle_reply::shorten_lists(display.as_ref().unwrap_or(value));
    // The roll-up below counts and groups the documents of the complete list.
    let value = &match value.get("internalDocsRollup") {
        Some(rollup) => {
            let mut shortened = shortened;
            shortened["internalDocsRollup"] = rollup.clone();
            shortened
        }
        None => shortened,
    };
    if matches!(label, "settled" | "discarded" | "rejected") {
        if let Some(rollup) = value.get("internalDocsRollup") {
            let mut display_value = value.clone();
            if let Some(record) = display_value.as_object_mut() {
                record.remove("internalDocsRollup");
                let notes = record
                    .get("notes")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let rendered_notes =
                    crate::delivery_review::render_settlement_internal_docs_notes(notes, rollup);
                if rendered_notes.is_empty() {
                    record.remove("notes");
                } else {
                    record.insert("notes".into(), Value::String(rendered_notes));
                }
            }
            return render_value_as(&display_value, label, Nested::Readable);
        }
    }
    let text = render_value_as(value, label, Nested::Readable);
    if label == "restamped" {
        // The fields don't say on their own that the correction is now recorded.
        return format!("work restamp succeeded.\n{text}");
    }
    text
}

/// One `key: value` line, or for a nested value under `Nested::Readable`, the
/// key followed by its fields.
fn render_field(key: &str, value: &Value, nested: Nested) -> String {
    if nested == Nested::Json || !(value.is_object() || value.is_array()) {
        return format!("{key}: {}", format_scalar(Some(value)));
    }
    if let Some(line) = known_nested_field(key, value) {
        return line;
    }
    let lines = readable_nested_lines(value, 1);
    match value {
        Value::Array(values) if values.is_empty() => format!("{key}: none"),
        Value::Object(object) if object.is_empty() => format!("{key}: none"),
        Value::Array(values)
            if values
                .iter()
                .all(|item| !item.is_object() && !item.is_array()) =>
        {
            format!(
                "{key}: {}",
                values
                    .iter()
                    .map(readable_scalar)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        _ => std::iter::once(format!("{key}:"))
            .chain(lines)
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// Nested settlement fields an agent acts on, each written as one sentence.
fn known_nested_field(key: &str, value: &Value) -> Option<String> {
    let object = value.as_object()?;
    match key {
        "recordedMergedRef" => {
            let requested = object.get("requested").and_then(Value::as_str);
            let sha = object
                .get("sha")
                .and_then(Value::as_str)
                .filter(|sha| !sha.is_empty());
            Some(match (sha, requested) {
                (Some(sha), Some(requested)) if sha == requested || sha.starts_with(requested) => {
                    format!("merged ref: {} (as requested)", short_sha(sha))
                }
                (Some(sha), Some(requested)) => {
                    format!("merged ref: {} (requested {requested})", short_sha(sha))
                }
                (Some(sha), None) => format!("merged ref: {}", short_sha(sha)),
                (None, Some(requested)) => {
                    format!("merged ref: {requested} (not resolved to a commit)")
                }
                (None, None) => "merged ref: none recorded".to_string(),
            })
        }
        "worktreeReclaim" => {
            if value["outcome"] == "held" {
                return Some(crate::internal_docs::render_reclaim_hold(value));
            }
            let outcome = object
                .get("outcome")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .replace('_', " ");
            Some(match object.get("deliveryKeptAt").and_then(Value::as_str) {
                Some(reference) => {
                    format!("worktree reclaim: {outcome}; delivery kept at {reference}")
                }
                None => format!("worktree reclaim: {outcome}"),
            })
        }
        _ => None,
    }
}

fn short_sha(sha: &str) -> &str {
    if sha.len() > 8 && sha.chars().all(|c| c.is_ascii_hexdigit()) {
        &sha[..8]
    } else {
        sha
    }
}

fn readable_scalar(value: &Value) -> String {
    match value {
        Value::Null => "-".to_string(),
        Value::Array(_) | Value::Object(_) => String::new(),
        value => js_string(Some(value)),
    }
}

/// A nested object or list as indented lines: object fields as `key: value`,
/// deeper objects indented under their key, lists of plain values joined with
/// commas, and lists of objects as `-` entries.
fn readable_nested_lines(value: &Value, depth: usize) -> Vec<String> {
    let indent = "  ".repeat(depth);
    match value {
        Value::Object(object) => object
            .iter()
            .flat_map(|(key, entry)| match entry {
                Value::Object(nested) if !nested.is_empty() => {
                    std::iter::once(format!("{indent}{key}:"))
                        .chain(readable_nested_lines(entry, depth + 1))
                        .collect::<Vec<_>>()
                }
                Value::Array(values)
                    if values
                        .iter()
                        .any(|item| item.is_object() || item.is_array()) =>
                {
                    std::iter::once(format!("{indent}{key}:"))
                        .chain(readable_nested_lines(entry, depth + 1))
                        .collect::<Vec<_>>()
                }
                Value::Object(_) => vec![format!("{indent}{key}: none")],
                Value::Array(values) if values.is_empty() => vec![format!("{indent}{key}: none")],
                Value::Array(values) => vec![format!(
                    "{indent}{key}: {}",
                    values
                        .iter()
                        .map(readable_scalar)
                        .collect::<Vec<_>>()
                        .join(", ")
                )],
                scalar => vec![format!("{indent}{key}: {}", readable_scalar(scalar))],
            })
            .collect(),
        Value::Array(values) => values
            .iter()
            .flat_map(|item| {
                if item.is_object() || item.is_array() {
                    let nested = readable_nested_lines(item, depth + 1);
                    match nested.split_first() {
                        Some((first, rest)) => {
                            std::iter::once(format!("{indent}- {}", first.trim_start()))
                                .chain(rest.iter().cloned())
                                .collect::<Vec<_>>()
                        }
                        None => vec![format!("{indent}- none")],
                    }
                } else {
                    vec![format!("{indent}- {}", readable_scalar(item))]
                }
            })
            .collect(),
        scalar => vec![format!("{indent}{}", readable_scalar(scalar))],
    }
}

fn render_value_as(value: &Value, label: &str, nested: Nested) -> String {
    if let Some(record) = value.as_object() {
        // Unintegrated settlements keep the delivery SHA in legacy merge fields for
        // storage compatibility. Those fields are not evidence of a requested merge.
        if record.get("integrated").and_then(Value::as_bool) == Some(false)
            && ["recordedMergedRef", "resolvedMergedRef", "mergedRef"]
                .iter()
                .any(|key| record.contains_key(*key))
        {
            let mut delivery = record.clone();
            for key in ["recordedMergedRef", "resolvedMergedRef", "mergedRef"] {
                delivery.remove(key);
            }
            return render_value_as(&Value::Object(delivery), label, nested);
        }
        if record.get("integrated").and_then(Value::as_bool) != Some(false)
            && !record.contains_key("integration")
        {
            if let (Some(paths), Some(merged)) = (
                record
                    .get("leftOut")
                    .and_then(Value::as_array)
                    .filter(|paths| !paths.is_empty()),
                record.get("resolvedMergedRef").and_then(Value::as_str),
            ) {
                let mut with_summary = record.clone();
                with_summary.insert(
                    "integration".into(),
                    Value::String(format!(
                        "partially integrated at {}\nleft out: {}",
                        &merged[..merged.len().min(8)],
                        paths
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )),
                );
                return render_value_as(&Value::Object(with_summary), label, nested);
            }
        }
        if let Some(version) = record
            .get("schema_version")
            .or_else(|| record.get("schemaVersion"))
        {
            if !supported_schema_version(version) {
                return format!(
                    "Error: unsupported work envelope schema_version={}.",
                    js_string(Some(version))
                );
            }
        }
    }
    match value {
        Value::Null => format!("{label}: none"),
        Value::String(value) => value.clone(),
        Value::Array(values) => render_records_as(values, label, nested),
        Value::Object(record) => {
            for key in ["items", "workItems", "work_items", "tasks", "executions"] {
                if let Some(values) = record.get(key).and_then(Value::as_array) {
                    let heading = if matches!(key, "items" | "workItems" | "work_items") {
                        label
                    } else {
                        key
                    };
                    let rest = record
                        .iter()
                        .filter(|(entry_key, _)| entry_key.as_str() != key)
                        .map(|(entry_key, entry_value)| {
                            render_field(entry_key, entry_value, nested)
                        })
                        .collect::<Vec<_>>();
                    return std::iter::once((!rest.is_empty()).then(|| rest.join("\n")))
                        .chain(std::iter::once(Some(render_records_as(
                            values, heading, nested,
                        ))))
                        .flatten()
                        .collect::<Vec<_>>()
                        .join("\n");
                }
            }
            let has_artifact = record
                .keys()
                .any(|key| key.to_ascii_lowercase().contains("artifact"));
            let lines = record
                .iter()
                .filter(|(key, value)| {
                    !value.is_null() && !(has_artifact && key.to_ascii_lowercase().contains("path"))
                })
                .map(|(key, value)| render_field(key, value, nested))
                .collect::<Vec<_>>();
            if lines.is_empty() {
                format!("{label}: none")
            } else {
                lines.join("\n")
            }
        }
        value => format!("{label}: {}", js_string(Some(value))),
    }
}

#[cfg(test)]
mod long_running_tool_tests {
    use super::*;

    #[test]
    fn list_flags_only_current_tools_over_an_hour_in_all_list_shapes() {
        let now = 30_000_000;
        for (name, elapsed, state, flags) in [
            ("ask", 8 * 3_600_000, "running", true),
            ("bash", 3_600_001, "running", true),
            ("bash", 3_600_000, "running", false),
            ("ask", 8 * 3_600_000, "cancelled", false),
            ("read", -1, "running", false),
        ] {
            let execution = json!({"backgroundTaskId":"bg_x", "state":state,
                "runningToolCall":{"name":name,"startedAtMs":now-elapsed}});
            for shape in ["items", "epics", "standaloneLeaves"] {
                let row = json!({"item":{"id":"wi_x"},"workItem":{"id":"wi_x"},
                    "executions":[execution.clone()], "newestExecution":execution});
                let value = json!({shape:[row]});
                let rendered = render_scoped_list(value.as_object().unwrap(), now);
                assert_eq!(
                    rendered.contains("open tool call:"),
                    flags,
                    "{shape}: {rendered}"
                );
                if flags {
                    assert!(
                        rendered.contains(&format!("open tool call: {name}")),
                        "{rendered}"
                    );
                    assert!(
                        rendered.contains(if name == "ask" { "8h" } else { "60m" }),
                        "{rendered}"
                    );
                }
            }
            let value = json!({"campaign":{"id":"ct_x"}, "rows":[{"id":"wi_x","newestExecution":execution}]});
            for rendered in [
                render_scoped_list(value.as_object().unwrap(), now),
                render_work_show(&value, now),
            ] {
                assert_eq!(rendered.contains("open tool call:"), flags, "{rendered}");
            }
        }
        let value = json!({"standaloneLeaves":[{"item":{"id":"wi_old"},"executions":[{
            "state":"running", "lastToolCall":{"name":"ask","atMs":1}
        }]}]});
        assert!(!render_scoped_list(value.as_object().unwrap(), now).contains("open tool call:"));
    }
}

#[cfg(test)]
mod build_output_tests {
    use super::{
        render_scoped_list, render_show_with_transcript, render_value_as, render_work_show,
        show_header, Nested,
    };

    #[test]
    fn work_show_names_the_checked_slice_sha() {
        let sha = "0123456789abcdef0123456789abcdef01234567";
        for (offending, state) in [
            (serde_json::Value::Null, "passed"),
            (serde_json::json!({"path": "outside.rs"}), "drift recorded"),
        ] {
            let shown = render_work_show(
                &serde_json::json!({"item": {"id": "slice-1"}, "dispatchCheck": {"base": sha, "offending": offending}}),
                0,
            );
            assert!(
                shown.contains(&format!("slice checked base: {sha} ({state})")),
                "{shown}"
            );
        }
    }
    use serde_json::{json, Value};

    #[tokio::test]
    async fn queued_work_show_and_list_explain_the_wait_without_a_transcript_or_activity_clock() {
        let execution = json!({"backgroundTaskId":"bg_queued", "state":"pending", "sessionId":null,
            "lastActivity":{"atMs":1}, "queue":{"since":43_200_000,"model":"provider/full","position":2,"owner":"agent_queue_owner"}});
        let value = json!({"item":{"id":"wi_queued","title":"Queued item","status":"open"},"executions":[execution.clone()]});
        let reads = std::cell::Cell::new(0);
        let shown = render_show_with_transcript(
            &json!({"value":value.clone(),"transcript":5,"nowMs":50_000_000}),
            |_| {
                reads.set(reads.get() + 1);
                async { Err::<Value, String>("a queued item has no transcript to read".into()) }
            },
        )
        .await
        .unwrap();
        assert_eq!(reads.get(), 0);
        let expected = "queued since 12:00Z on provider/full, position 2; no session yet; owner agent_queue_owner";
        let text = shown["rendered_text"].as_str().unwrap();
        assert!(text.contains(expected), "{text}");
        assert!(
            !text.contains("transcript unavailable") && !text.contains("activity:"),
            "{text}"
        );
        let listed = render_scoped_list(
            json!({"standaloneLeaves":[value]}).as_object().unwrap(),
            50_000_000,
        );
        assert!(listed.contains(expected), "{listed}");
        assert!(!listed.contains("activity:"), "{listed}");
        let campaign = show_header::campaign_row_line(
            &json!({"id":"wi_slice","title":"Slice","newestExecution":execution}),
        );
        assert!(campaign.contains(expected), "{campaign}");
    }

    #[test]
    fn routing_held_work_show_and_list_explain_the_next_try_with_or_without_a_model() {
        let execution = json!({"backgroundTaskId":"bg_held", "state":"pending", "sessionId":null,
            "routing":{"requirements":{"iq":40,"eq":0}},
            "queue":{"since":43_200_000,"nextTryAt":43_260_000,"reason":"paid_choice",
                "paidPlans":["example-ai"],"position":2,"model":""}});
        let mut selected = execution.clone();
        selected["queue"]["model"] = json!("provider/full");
        selected["queue"]["reason"] = json!("concurrency_full");
        for (execution, queue_line, why) in [
            (
                execution,
                "queued since 12:00Z; no session yet",
                "A pay-per-use key could do this job (example-ai)",
            ),
            (
                selected,
                "queued since 12:00Z on provider/full, position 2; no session yet",
                "Every model that meets the request is at its concurrency limit.",
            ),
        ] {
            let value = json!({"item":{"id":"wi_held","title":"Held item","status":"open"},"executions":[execution]});
            let shown = render_work_show(&value, 43_201_000);
            assert!(
                shown.lines().any(|line| line == "routing: iq 40 · eq 0"),
                "{shown}"
            );
            let listed = render_scoped_list(
                json!({"standaloneLeaves":[value]}).as_object().unwrap(),
                43_201_000,
            );
            for text in [shown, listed] {
                assert!(text.contains(queue_line), "{text}");
                assert!(text.contains(why), "{text}");
                assert!(text.contains("Next try at 1970-01-01T12:01:00Z."), "{text}");
            }
        }
    }

    #[test]
    fn work_settlement_retry_renders_partial_record() {
        let rendered = render_value_as(
            &json!({"alreadySettled": true, "resolvedMergedRef": "abc123456789", "leftOut": ["investigation.md"]}),
            "already settled",
            Nested::Json,
        );
        assert!(
            rendered.contains("partially integrated at abc12345\nleft out: investigation.md"),
            "{rendered}"
        );
    }

    #[test]
    fn work_show_leads_with_the_settlement_before_a_later_execution_failure() {
        let rendered = render_work_show(
            &json!({
                "schema_version": 1,
                "item": {"id": "wi_settled", "status": "done"},
                "executions": [{"backgroundTaskId": "bg_1", "state": "error", "failureDetail": "429: rate limit"}],
                "delivery": {"status": "error", "error": "429: rate limit"},
                "settledDelivery": {
                    "operationId": "wso_1", "mergedRef": "4444444444444444", "policy": "partial",
                    "integrated": true, "mergedWithChanges": ["a.ts", "b.ts"], "leftOut": [],
                    "settledDelivery": "982da798222935e8", "workQuality": 78, "settledAt": 0,
                    "laterFailure": {"backgroundTaskId": "bg_1", "status": "error",
                        "terminalReason": "session_error", "error": "429:\n rate limit", "laterRevision": true}
                }
            }),
            0,
        );
        assert!(
            rendered.starts_with(
                "settled · score 78 · merged with changes at 4444444444444444\nwi_settled ·  · done\n"
            ),
            "{rendered}"
        );
        assert!(!rendered.contains("settledDelivery:"), "{rendered}");
        assert!(!rendered.contains("No successful delivery"), "{rendered}");
        assert!(rendered.contains("failed: 429: rate limit"), "{rendered}");
    }

    #[test]
    fn work_show_renders_partial_settlement() {
        let rendered = render_work_show(
            &json!({
                "item": {"id": "wi_1", "status": "done"}, "executions": [],
                "settledDelivery": {"integrated": true, "policy": "partial", "workQuality": 78, "mergedRef": "abc12345", "leftOut": ["investigation.md"]}
            }),
            0,
        );
        assert!(
            rendered.starts_with(
                "settled · score 78 · partially integrated at abc12345 · left out 1 path(s)\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn work_show_names_the_build_output_removed_from_an_execution() {
        let now = 10 * 3_600_000;
        let rendered = render_work_show(
            &json!({
                "id": "wi_1",
                "executions": [{
                    "backgroundTaskId": "bg_1",
                    "state": "completed",
                    "buildOutputRemoved": {
                        "removedAt": now - 3 * 3_600_000,
                        "bytes": 4_200_000_000_u64,
                        "entries": [
                            {"path": "target", "bytes": 4_190_000_000_u64},
                            {"path": "node_modules/.cache", "bytes": 10_000_000}
                        ]
                    }
                }]
            }),
            now,
        );
        assert!(
            rendered.contains(
                "build output removed from bg_1 3h ago: target, node_modules/.cache (free disk space rose by about 4.2 GB meanwhile; a revived task rebuilds it)"
            ),
            "{rendered}"
        );
        assert!(
            !rendered.contains("\"entries\""),
            "the record renders as a line, not a JSON cell: {rendered}"
        );
    }

    #[test]
    fn work_show_names_a_failed_prepare_build_on_its_execution() {
        let rendered = render_work_show(
            &json!({
                "id": "wi_1",
                "executions": [{
                    "backgroundTaskId": "bg_1",
                    "state": "running",
                    "prepareBuildFailure": "Prepare build failed: command `bun run build`, exit 1, timeout false, duration 2.0 s; full log: /log; the worker launched without that build's output"
                }]
            }),
            10 * 3_600_000,
        );
        assert!(
            rendered.contains("bg_1: Prepare build failed: command `bun run build`, exit 1, timeout false, duration 2.0 s; full log: /log"),
            "{rendered}"
        );
    }

    #[test]
    fn work_show_names_the_model_after_a_launch_route_switch() {
        let rendered = render_work_show(
            &json!({
                "id": "wi_1",
                "executions": [{
                    "backgroundTaskId": "bg_1",
                    "state": "running",
                    "model": "anthropic/claude-opus-4-8",
                    "routeSwitches": [{
                        "from": "google/antigravity-gemini-3.8-flash",
                        "to": "anthropic/claude-opus-4-8",
                        "reason": "provider quota exhausted before any tool call ran",
                        "at": 1,
                        "run": "run-1"
                    }]
                }]
            }),
            10,
        );
        assert!(
            rendered.contains("worker bg_1 · anthropic/claude-opus-4-8"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("\"run-1\""),
            "route metadata must not leak into the header: {rendered}"
        );
    }

    #[test]
    fn work_show_names_a_head_pin_beside_the_running_model() {
        let rendered = render_work_show(
            &json!({"id":"wi_pin","title":"pinned work","status":"open","executions":[{"backgroundTaskId":"bg_pin","state":"running","model":"openai/gpt-5.5","variant":"medium","modelPin":"openai/gpt-5.5:high"}]}),
            1000,
        );
        assert!(
            rendered.contains("model pinned by head: openai/gpt-5.5:high"),
            "{rendered}"
        );
        assert!(
            rendered.contains("openai/gpt-5.5 (medium)"),
            "the current stepped-down tier remains visible: {rendered}"
        );
    }
}

#[cfg(test)]
mod stall_tests {
    use super::{render_scoped_list, render_work_show};
    use serde_json::{json, Value};

    #[test]
    fn failed_follow_up_replaces_show_and_list_waiting_state() {
        let execution = json!({"backgroundTaskId":"bg_1","state":"completed","followUpFailure":"module_warming"});
        let shown = render_work_show(
            &json!({"item":{"id":"wi_1","status":"in_progress"},"executions":[execution.clone()],
            "waiting_on_you":{"action":"status_unconfirmed","nextInvocation":"old waiting instruction"}}),
            1000,
        );
        assert!(
            shown.contains("follow-up not delivered: module_warming"),
            "{shown}"
        );
        assert!(!shown.contains("old waiting instruction"), "{shown}");
        let campaign = json!({"campaign":{"id":"ct_1","phase":"dispatch"},
            "rows":[{"id":"wi_1","status":"in_progress","newestExecution":execution.clone()}]});
        let campaign_text = render_scoped_list(campaign.as_object().unwrap(), 1000);
        assert!(
            campaign_text.contains("follow-up not delivered: module_warming"),
            "{campaign_text}"
        );
        assert!(!campaign_text.contains(" · delivered"), "{campaign_text}");
        for extra in [
            json!({}),
            json!({"standaloneLeaves":[{"item":{"id":"wi_1"},"executions":[execution.clone()]}]}),
            json!({"items":[{"workItem":{"id":"wi_1"},"newestExecution":execution.clone()}]}),
        ] {
            let mut value = json!({"waiting_on_you":[{"kind":"delivered","workItemId":"wi_1","backgroundTaskId":"bg_1",
                "delivery":"merged","readyToSettle":true,"deliveryDetail":"old settle instruction","followUpFailure":"module_warming"}]});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let text = render_scoped_list(value.as_object().unwrap(), 1000);
            assert!(
                text.contains("follow-up not delivered: module_warming"),
                "{text}"
            );
            for stale in [
                "settle wi_1",
                "WAITING ON YOU",
                "waiting on you",
                "old settle instruction",
            ] {
                assert!(!text.contains(stale), "{text}");
            }
        }
    }

    #[test]
    fn waiting_list_renders_merged_readiness_and_budget_continuation() {
        let value = json!({"waitingOnly":true,"continuation":"100:bg_merged","waiting_on_you":[
            {"kind":"delivered","workItemId":"wi_merged","backgroundTaskId":"bg_merged","delivery":"merged","readyToSettle":true},
            {"kind":"delivered","workItemId":"wi_unknown","backgroundTaskId":"bg_unknown","delivery":"unknown","deliveryDetail":"Git budget exhausted; inspect with work show"}
        ]});
        let text = render_scoped_list(value.as_object().unwrap(), 1000);
        assert!(text.contains("merged · ready to settle"), "{text}");
        assert!(
            text.contains("Git budget exhausted; inspect with work show"),
            "{text}"
        );
        assert!(text.contains("List cut by Git budget; continue with work(action=\"list\", waiting=true, after=\"100:bg_merged\")"), "{text}");
    }

    #[test]
    fn waiting_list_renders_settling_unblocks_with_bounded_aliases() {
        for (count, aliases, expected) in [
            (1, json!(["F3"]), "settling unblocks 1 slice (F3)"),
            (
                3,
                json!(["F3", "G1", "G2"]),
                "settling unblocks 3 slices (F3, G1, G2)",
            ),
            (
                5,
                json!(["F3", "G1", "G2", "G3"]),
                "settling unblocks 5 slices (F3, G1, G2, G3, …)",
            ),
        ] {
            let value = json!({"waitingOnly":true,"waiting_on_you":[
                {"kind":"delivered","workItemId":"wi_merged","backgroundTaskId":"bg_merged","delivery":"merged","readyToSettle":true,"unblocks":count,"unblocks_aliases":aliases}
            ]});
            let text = render_scoped_list(value.as_object().unwrap(), 1000);
            assert!(
                text.contains(&format!("merged · ready to settle · {expected}")),
                "{text}"
            );
        }
    }

    #[test]
    fn waiting_list_without_dependents_renders_unchanged() {
        let value = json!({"waitingOnly":true,"waiting_on_you":[
            {"kind":"delivered","workItemId":"wi_standalone","backgroundTaskId":"bg_standalone","delivery":"merged","readyToSettle":true,"ageMs":0},
            {"kind":"delivered","workItemId":"wi_slice","backgroundTaskId":"bg_slice","delivery":"merged","readyToSettle":true,"ageMs":0,"unblocks":0,"unblocks_aliases":[]}
        ]});
        assert_eq!(render_scoped_list(value.as_object().unwrap(), 1000), "2 waiting on you\n\nWAITING ON YOU\nsettle wi_standalone (bg_standalone) · age 0s · delivery: merged · ready to settle\nsettle wi_slice (bg_slice) · age 0s · delivery: merged · ready to settle");
    }

    /// 2026-01-01T00:00:00Z.
    const DAY: i64 = 1_767_225_600_000;
    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;
    /// 21:04 UTC that day.
    const BASH_STARTED: i64 = DAY + 21 * HOUR + 4 * MINUTE;

    fn running_execution(now: i64, extra: Value) -> Value {
        let mut execution = json!({
            "backgroundTaskId": "bg_1",
            "state": "running",
            // The running call's own updates keep this fresh.
            "lastActivity": {"atMs": now - 4_000, "source": "candidacy"},
            "lastToolCall": {"name": "bash", "atMs": now - 4_000},
            "launchedAtMs": DAY,
        });
        for (key, value) in extra.as_object().unwrap() {
            execution[key] = value.clone();
        }
        execution
    }

    fn show(now: i64, execution: Value) -> String {
        render_work_show(&json!({"id": "wi_1", "executions": [execution]}), now)
    }

    #[test]
    fn liveness_alone_does_not_claim_the_newest_transcript_is_in_a_tool() {
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"runningToolCall": {"name": "bash", "startedAtMs": BASH_STARTED, "source": "candidacy"}}),
            ),
        );
        assert!(
            rendered.contains("now: idle since 2026-01-01T22:14:56Z"),
            "{rendered}"
        );
        assert!(!rendered.contains("4s ago"), "{rendered}");
        assert!(!rendered.contains("now: in tool"), "{rendered}");
        assert!(
            !rendered.contains("runningToolCall"),
            "rendered as a line, not a table cell: {rendered}"
        );
    }

    #[test]
    fn a_bash_running_for_71_minutes_renders_in_bash_for_71m_in_the_list() {
        // The list retains its liveness progress; show gets its now line from the transcript.
        let now = BASH_STARTED + 71 * MINUTE;
        let execution = running_execution(
            now,
            json!({"runningToolCall": {"name": "bash", "startedAtMs": BASH_STARTED}}),
        );
        let listed = render_scoped_list(
            json!({"standaloneLeaves": [{"item": {"id": "wi_1", "status": "in_progress"}, "executions": [execution]}]})
                .as_object()
                .unwrap(),
            now,
        );
        assert!(
            listed.contains("activity: in bash for 71m (started 21:04 UTC)"),
            "{listed}"
        );
    }

    #[test]
    fn a_short_liveness_call_does_not_render_an_activity_line_in_show() {
        let now = BASH_STARTED + 12 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"runningToolCall": {"name": "bash", "startedAtMs": BASH_STARTED}}),
            ),
        );
        assert!(
            rendered.contains("now: idle since 2026-01-01T21:15:56Z"),
            "{rendered}"
        );
        assert!(!rendered.contains("possibly stalled"), "{rendered}");
        assert!(!rendered.contains("activity:"), "{rendered}");
    }

    #[test]
    fn commit_and_file_change_times_render_in_utc_with_their_age() {
        let commit = DAY + 8 * HOUR + 8 * MINUTE;
        let changed = DAY + 8 * HOUR + 11 * MINUTE;
        let now = changed + 14 * HOUR;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"lastCommit": {"atMs": DAY, "subject": "worker commit"}, "worktreeActivity": {"lastCommitAtMs": commit, "lastFileChangeAtMs": changed}}),
            ),
        );
        assert!(
            rendered.contains(
                "last commit 2026-01-01T08:08:00Z (14h 3m) \"worker commit\" · last file change 2026-01-01T08:11:00Z (14h)"
            ),
            "{rendered}"
        );
        assert!(!rendered.contains("worktreeActivity"), "{rendered}");

        let no_commit = show(
            now,
            running_execution(
                now,
                json!({"worktreeActivity": {"lastCommitAtMs": null, "lastFileChangeAtMs": changed}}),
            ),
        );
        assert!(
            no_commit.contains("no commit yet · last file change 2026-01-01T08:11:00Z"),
            "{no_commit}"
        );
    }

    // Whether a worker is stalled is decided once, by core's stall watchdog
    // (worker_liveness::stall_watchdog), with the configured thresholds and the compile-slot
    // exemption; its threshold tests live there. The renderer only prints that verdict, so
    // `work show` cannot call a worker stalled that the watchdog (and the parent notice and
    // the sentinel) do not, or the other way round.

    #[test]
    fn the_watchdog_verdict_renders_as_one_possibly_stalled_line() {
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({
                    "runningToolCall": {"name": "bash", "startedAtMs": BASH_STARTED},
                    "stallWatch": {"status": "possibly_stalled", "summary": "long tool call: it has been in `bash` for 71 min"},
                }),
            ),
        );
        assert!(
            rendered.contains("possibly stalled: long tool call: it has been in `bash` for 71 min"),
            "{rendered}"
        );
        assert_eq!(
            rendered.matches("possibly stalled").count(),
            1,
            "{rendered}"
        );
        assert!(
            !rendered.contains("stallWatch"),
            "a line, not a table cell: {rendered}"
        );

        let queued = show(
            now,
            running_execution(
                now,
                json!({"stallWatch": {"status": "waiting_for_compile_slot", "summary": "it has been in `bash` for 40 min running `cargo test` (not a stall)"}}),
            ),
        );
        assert!(
            queued.contains("waiting for a compile slot: it has been in `bash`"),
            "{queued}"
        );
        assert!(!queued.contains("possibly stalled"), "{queued}");
    }

    #[test]
    fn a_progressing_watchdog_verdict_is_not_rendered_as_stalled() {
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"stallWatch": {"status": "progressing", "summary": "long tool call, still progressing: output is still growing"}}),
            ),
        );
        assert!(
            rendered.contains("still progressing: long tool call"),
            "{rendered}"
        );
        assert!(!rendered.contains("possibly stalled"), "{rendered}");
    }

    #[test]
    fn idle_held_build_slots_render_as_stalled_not_as_queued() {
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"stallWatch": {"status": "build_slots_idle", "summary": "build slots held by idle processes; holder pid 901 running sccache"}}),
            ),
        );
        assert!(
            rendered.contains("stalled: build slots held by idle processes"),
            "{rendered}"
        );
        assert!(rendered.contains("holder pid 901"), "{rendered}");
        assert!(
            !rendered.contains("waiting for a compile slot"),
            "{rendered}"
        );
        assert!(!rendered.contains("possibly stalled"), "{rendered}");
    }

    #[test]
    fn without_a_watchdog_verdict_no_row_is_called_stalled() {
        // A 71-minute call and a quiet worktree are shown as facts; only the watchdog says
        // "stalled" (it may know the call is queued for a compile slot, or use other thresholds).
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({
                    "worktreeActivity": {"lastCommitAtMs": null, "lastFileChangeAtMs": DAY},
                    "runningToolCall": {"name": "bash", "startedAtMs": BASH_STARTED},
                }),
            ),
        );
        assert!(rendered.contains("no commit yet"), "{rendered}");
        assert!(!rendered.contains("possibly stalled"), "{rendered}");
    }

    #[test]
    fn work_show_drops_the_tail_block_even_for_a_running_tool() {
        let now = BASH_STARTED + 71 * MINUTE;
        let rendered = show(
            now,
            running_execution(
                now,
                json!({"tail": {"kind": "tool_call", "name": "bash", "state": "running", "header": "tool call bash (running)", "startedAtMs": BASH_STARTED, "streaming": true}}),
            ),
        );
        assert!(!rendered.contains("tail"), "{rendered}");
        assert!(!rendered.contains("streaming"), "{rendered}");
        assert!(!rendered.contains("tool call bash"), "{rendered}");
    }
}

#[cfg(test)]
mod action_value_tests {
    use super::{dispatch, render_value_as, Nested, OP_RENDER_VALUE};
    use serde_json::{json, Value};

    fn render(value: Value, label: &str) -> String {
        dispatch(OP_RENDER_VALUE, &json!({ "value": value, "label": label }))
            .expect("render_value must succeed")["rendered_text"]
            .as_str()
            .expect("rendered_text")
            .to_string()
    }

    // A live settle reply printed `recordedMergedRef: {"requested":…}` and
    // `worktreeReclaim: {"deliveryKeptAt":…}`. Mutation replies are read by an
    // agent, so nested values read as text.
    #[test]
    fn settle_reply_writes_nested_fields_as_sentences() {
        let text = render(
            json!({
                "resolvedMergedRef": "89266a07c0ffee1234567890abcdef1234567890",
                "recordedMergedRef": {
                    "requested": "89266a07c0ffee1234567890abcdef1234567890",
                    "sha": "89266a07c0ffee1234567890abcdef1234567890"
                },
                "worktreeReclaim": {
                    "outcome": "scheduled",
                    "deliveryKeptAt": "refs/alfonso/accepted/bg_1"
                },
                "absentManifestNoise": ["a.log", "b.log"],
                "nextAction": "review the settlement state with work.show before dispatching a follower"
            }),
            "settled",
        );
        assert!(
            text.contains("merged ref: 89266a07 (as requested)"),
            "{text}"
        );
        assert!(
            text.contains(
                "worktree reclaim: scheduled; delivery kept at refs/alfonso/accepted/bg_1"
            ),
            "{text}"
        );
        assert!(text.contains("absentManifestNoise: a.log, b.log"), "{text}");
        assert!(!text.contains("{\""), "settle reply holds JSON: {text}");
        assert!(
            !text.contains("[\""),
            "settle reply holds a JSON list: {text}"
        );
    }

    #[test]
    fn settle_reply_rolls_up_large_internal_doc_notes_but_keeps_collision_and_authored_rows() {
        let mut skipped = (0..1_000)
            .map(|index| {
                json!({
                    "path": format!(".cortexkit/internal-docs/agent-data-verification/tmp/store-{index:04}.db"),
                    "size": 4_500,
                    "reason": "scratch",
                })
            })
            .collect::<Vec<_>>();
        skipped.extend((0..6).map(|index| {
            json!({
                "path": format!(".cortexkit/internal-docs/reports/report-{index}.md"),
                "size": 100 + index,
                "reason": "internal_doc_total_cap (8 MiB)",
            })
        }));
        let mut notes = String::from("Internal docs not carried:\n");
        for doc in &skipped {
            notes.push_str(&format!(
                "  {} · {} bytes · {}\n",
                doc["path"].as_str().unwrap(),
                doc["size"].as_u64().unwrap(),
                doc["reason"].as_str().unwrap(),
            ));
        }
        notes.push_str("updated: fast-forward.md\nCarry baseline: no launch record; legacy keep-both behavior.\nkept both: existing.md unchanged; incoming written to existing.bg_1.md");
        let original = notes.clone();
        let value = json!({
            "notes": notes,
            "internalDocsRollup": {
                "itemId": "wi_internal_docs",
                "carriedCount": 7,
                "carriedBytes": 512,
                "skipped": skipped,
            },
        });

        let rendered = render(value.clone(), "settled");
        assert!(
            rendered.lines().count() < 20,
            "{} lines:\n{rendered}",
            rendered.lines().count()
        );
        assert!(
            rendered.contains("Internal docs: 7 carried · 512 bytes · 1006 not carried"),
            "{rendered}"
        );
        assert!(rendered.contains("1000 files"), "{rendered}");
        assert!(rendered.contains("updated: fast-forward.md"), "{rendered}");
        assert!(
            rendered.contains("Carry baseline: no launch record; legacy keep-both behavior."),
            "{rendered}"
        );
        assert!(
            rendered.contains("scratch: 1000 files · 4.5 MB"),
            "{rendered}"
        );
        assert!(
            rendered
                .contains("kept both: existing.md unchanged; incoming written to existing.bg_1.md"),
            "{rendered}"
        );
        for index in 0..6 {
            assert!(
                rendered.contains(&format!(
                    "report-{index}.md · {} bytes · not carried: delivery total reached 8 MiB",
                    100 + index
                )),
                "{rendered}"
            );
        }
        assert!(rendered.contains("work show id=wi_internal_docs paths=[\".cortexkit/internal-docs/agent-data-verification/tmp/\"] drills in."), "{rendered}");
        let first = rendered.find("report-0.md").unwrap();
        let last = rendered.find("report-5.md").unwrap();
        assert!(first < last, "{rendered}");
        assert_eq!(
            value["notes"].as_str(),
            Some(original.as_str()),
            "structured settlement notes stay complete"
        );
        assert_eq!(
            value["internalDocsRollup"]["skipped"]
                .as_array()
                .unwrap()
                .len(),
            1006
        );
    }

    #[test]
    fn settle_reply_keeps_all_three_small_not_carried_files_visible() {
        let skipped = (0..3)
            .map(|index| {
                json!({
                    "path": format!(".cortexkit/internal-docs/reports/small-{index}.md"),
                    "size": index + 1,
                    "reason": "internal_doc_total_cap (8 MiB)",
                })
            })
            .collect::<Vec<_>>();
        let notes = skipped
            .iter()
            .map(|doc| {
                format!(
                    "  {} · {} bytes · {}",
                    doc["path"].as_str().unwrap(),
                    doc["size"].as_u64().unwrap(),
                    doc["reason"].as_str().unwrap()
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let value = json!({
            "notes": format!("Internal docs not carried:\n{notes}"),
            "internalDocsRollup": {
                "itemId": "wi_small_docs",
                "carriedCount": 0,
                "carriedBytes": 0,
                "skipped": skipped,
            },
        });

        let rendered = render(value, "settled");
        for index in 0..3 {
            assert!(
                rendered.contains(&format!("small-{index}.md")),
                "{rendered}"
            );
        }
    }

    #[test]
    fn discard_and_reject_replies_render_the_internal_doc_rollup_like_settle() {
        let value = json!({
            "notes": "Internal docs carried: 1",
            "internalDocsRollup": {
                "itemId": "wi_discard_docs",
                "carriedCount": 1,
                "carriedBytes": 42,
                "skipped": [],
            },
        });
        let settled = render(value.clone(), "settled");
        assert!(settled.contains("Internal docs: 1 carried"), "{settled}");
        for label in ["discarded", "rejected"] {
            assert_eq!(render(value.clone(), label), settled);
        }
    }

    #[test]
    fn unintegrated_settle_reply_names_only_the_accepted_delivery_and_kept_ref() {
        let tip = "b719803e8068da9fd488c22e81128826992cabbb";
        let kept = "refs/alfonso/accepted/bg_delivery";
        for already_settled in [false, true] {
            let mut value = json!({
                "alreadySettled": already_settled,
                "integrated": false,
                "resolvedMergedRef": tip,
                "provenanceRef": tip,
                "acceptedRef": kept,
            });
            if !already_settled {
                value["recordedMergedRef"] = json!({"requested": tip, "sha": tip});
                value["worktreeReclaim"] = json!({"outcome": "scheduled", "deliveryKeptAt": kept});
            }
            let original = value.clone();
            for nested in [Nested::Readable, Nested::Json] {
                let text = render_value_as(&value, "settled", nested);
                assert!(!text.to_lowercase().contains("merged ref"), "{text}");
                assert!(!text.contains("MergedRef"), "{text}");
                assert!(text.contains(&format!("provenanceRef: {tip}")), "{text}");
                assert!(text.contains(&format!("acceptedRef: {kept}")), "{text}");
                assert!(text.contains("integrated: false"), "{text}");
            }
            assert_eq!(
                value, original,
                "rendering must not mutate the stored outcome"
            );
        }
    }

    #[test]
    fn restamp_reply_names_a_branch_that_resolved_elsewhere() {
        let text = render(
            json!({
                "recordedMergedRef": { "requested": "main", "sha": "8a7f92b4512e00" },
                "nextAction": "review affected work state before any downstream dispatch"
            }),
            "restamped",
        );
        assert!(
            text.contains("merged ref: 8a7f92b4 (requested main)"),
            "{text}"
        );
        assert!(!text.contains("{\""), "restamp reply holds JSON: {text}");
    }

    #[test]
    fn discard_reply_writes_an_unknown_nested_object_as_indented_fields() {
        let text = render(
            json!({
                "ok": true,
                "campaignRecovery": { "recoveryKind": "restart", "rearmEpoch": 2 },
                "orphanedCommit": { "sha": "abc", "branch": "task/x", "reachableElsewhere": false }
            }),
            "discarded",
        );
        let lines = text.lines().collect::<Vec<_>>();
        for line in [
            "campaignRecovery:",
            "  recoveryKind: restart",
            "  rearmEpoch: 2",
            "orphanedCommit:",
            "  sha: abc",
            "  branch: task/x",
            "  reachableElsewhere: false",
            "ok: true",
        ] {
            assert!(lines.contains(&line), "missing line {line:?} in {text}");
        }
        assert!(!text.contains("{\""), "discard reply holds JSON: {text}");
    }
}

#[cfg(test)]
mod unicode_truncation_tests {
    #[test]
    fn render_truncation_keeps_emoji_intact_at_utf16_cut_points() {
        let text = "éab😀tail";
        assert_eq!(crate::peer_render::truncate_inbox_body(text, 4), "éab…");
        assert_eq!(super::truncate_line(text, 5), "éab…");
        assert_eq!(super::transcript::cut(text, 4), "éab");
        assert_eq!(super::truncate_line(text, 0), "");
    }
}
