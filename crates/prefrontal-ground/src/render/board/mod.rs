//! Board tool rendering owned by the module.

use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const OP_RENDER: &str = "board.render";

/// A board holds at most this many lanes, so a longer list can't be right.
const MAX_SHOWN_LANES: usize = 20;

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

pub fn render(input: &Value) -> Result<Value, RenderError> {
    let rendered_text = render_case(input)?;
    Ok(Value::Object(Map::from_iter([(
        "rendered_text".to_string(),
        Value::String(rendered_text),
    )])))
}

fn render_case(input: &Value) -> Result<String, RenderError> {
    let args = object_field(input, "args")?;
    let verb = string_field(args, "verb")?;
    let now_ms = input
        .get("now_ms")
        .and_then(Value::as_i64)
        .ok_or_else(|| RenderError::invalid("board.render requires integer now_ms"))?;

    match verb {
        "show" => render_show(args, input.get("reply"), now_ms),
        "update" => render_update_request(args, input.get("reply")),
        other => Err(RenderError::invalid(format!(
            "board.render has unsupported verb '{other}'"
        ))),
    }
}

fn render_show(
    args: &Map<String, Value>,
    reply: Option<&Value>,
    now_ms: i64,
) -> Result<String, RenderError> {
    if args
        .get("ops")
        .and_then(Value::as_array)
        .is_some_and(|ops| !ops.is_empty())
    {
        let detail = reply
            .and_then(|value| value.get("detail"))
            .ok_or_else(|| RenderError::invalid("board.render show detail reply is missing"))?;
        return Ok(render_detail(detail, now_ms));
    }

    if let Some(message) = reply_error(reply) {
        return Ok(format!("Error: {message}"));
    }
    let state = reply
        .and_then(|value| value.get("state"))
        .and_then(Value::as_object)
        .ok_or_else(|| RenderError::invalid("board.render show state reply is missing"))?;

    let digest = args.get("digest").and_then(Value::as_bool) == Some(true);
    let selectors = lane_selectors(args)?;
    if !selectors.is_empty() {
        return Ok(render_selected_lanes(state, &selectors, |lane| {
            if digest {
                compact_agent_lane(lane, now_ms)
            } else {
                render_lane(lane, now_ms, false).join("\n")
            }
        }));
    }
    if digest {
        return Ok(compact_state(state, now_ms));
    }
    Ok(render_board_show(state, now_ms))
}

fn render_update_request(
    args: &Map<String, Value>,
    reply: Option<&Value>,
) -> Result<String, RenderError> {
    let operations = args
        .get("ops")
        .and_then(Value::as_array)
        .filter(|ops| !ops.is_empty());
    let Some(operations) = operations else {
        return Ok("Error: update requires at least one op.".to_string());
    };
    if let Some(message) = reply_error(reply) {
        return Ok(format!("Error: {message}"));
    }
    let outcome = reply
        .and_then(|value| value.get("update"))
        .and_then(Value::as_object)
        .ok_or_else(|| RenderError::invalid("board.render update reply is missing"))?;
    Ok(render_board_update(outcome, operations))
}

fn reply_error(reply: Option<&Value>) -> Option<&str> {
    reply?.get("error")?.get("message")?.as_str()
}

fn object_field<'a>(value: &'a Value, key: &str) -> Result<&'a Map<String, Value>, RenderError> {
    value
        .get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| RenderError::invalid(format!("board.render requires object {key}")))
}

fn string_field<'a>(value: &'a Map<String, Value>, key: &str) -> Result<&'a str, RenderError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| RenderError::invalid(format!("board.render requires string {key}")))
}

fn string(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str)
}

fn number(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64)
}

fn truthy_string(value: Option<&Value>) -> Option<&str> {
    string(value).filter(|text| !text.is_empty())
}

fn digest_line(block: &Map<String, Value>, include_urgency: bool) -> String {
    let digest = block.get("digest").and_then(Value::as_object);
    let mut parts = Vec::new();
    if let Some(title) = digest
        .and_then(|value| string(value.get("title")))
        .or_else(|| string(block.get("blockId")))
        .filter(|title| !title.is_empty())
    {
        parts.push(title);
    }
    if let Some(line2) = digest.and_then(|value| truthy_string(value.get("line2"))) {
        parts.push(line2);
    }
    if let Some(badge) = digest.and_then(|value| truthy_string(value.get("badge"))) {
        parts.push(badge);
    }
    if include_urgency {
        if let Some(urgency) = digest.and_then(|value| truthy_string(value.get("urgency"))) {
            parts.push(urgency);
        }
    }
    parts.join(" · ")
}

fn render_block(block: &Map<String, Value>) -> String {
    let block_id = string(block.get("blockId")).unwrap_or_default();
    let kind = string(block.get("kind")).unwrap_or_default();
    let revision = number(block.get("rev")).unwrap_or_default();
    match string(block.get("lane")) {
        Some("status") => {
            let props = block.get("props").and_then(Value::as_object);
            let text = props
                .and_then(|value| string(value.get("text")))
                .map(str::to_string)
                .unwrap_or_else(|| digest_line(block, false));
            let waits = props
                .and_then(|value| value.get("waits"))
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|wait| {
                    let wait = wait.as_object()?;
                    Some(format!(
                        "{} <- {}",
                        string(wait.get("label"))?,
                        string(wait.get("on"))?
                    ))
                })
                .collect::<Vec<_>>();
            let waits_clause = if waits.is_empty() {
                String::new()
            } else {
                format!(" | waiting: {}", waits.join(", "))
            };
            format!("{block_id} {kind} rev {revision}: {text}{waits_clause}")
        }
        Some("asks") => format!(
            "{block_id} {kind} rev {revision}: {}",
            digest_line(block, true)
        ),
        Some("artifacts") => {
            let digest = block.get("digest").and_then(Value::as_object);
            let mut parts = Vec::new();
            if let Some(title) = digest
                .and_then(|value| string(value.get("title")))
                .or_else(|| Some(block_id))
                .filter(|title| !title.is_empty())
            {
                parts.push(title);
            }
            if let Some(line2) = digest.and_then(|value| truthy_string(value.get("line2"))) {
                parts.push(line2);
            }
            format!("{block_id} {kind}: {}", parts.join(" · "))
        }
        _ => format!(
            "{block_id} {kind} rev {revision}: {}",
            digest_line(block, false)
        ),
    }
}

fn fold_identical_waits(descriptions: &[String]) -> Vec<String> {
    // A wait lookup repeats one line per blocked item, so fifteen items on the
    // same work reference print the same description fifteen times. Fold repeats
    // into one entry with a count, keeping first-appearance order and
    // leaving distinct waits distinct.
    let mut folded: Vec<(String, usize)> = Vec::new();
    for description in descriptions {
        if let Some(entry) = folded
            .iter_mut()
            .find(|(candidate, _)| candidate == description)
        {
            entry.1 += 1;
        } else {
            folded.push((description.clone(), 1));
        }
    }
    folded
        .into_iter()
        .map(|(description, count)| {
            if count > 1 {
                format!("{description} ×{count}")
            } else {
                description
            }
        })
        .collect()
}

fn compact_agent_lane(lane: &Map<String, Value>, now_ms: i64) -> String {
    let id = string(lane.get("id")).unwrap_or_default();
    let title = string(lane.get("title")).unwrap_or_default();
    let status = string(lane.get("status")).unwrap_or_default();
    let items = lane
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let total = items.len();
    let done = items
        .iter()
        .filter_map(Value::as_object)
        .filter(|item| string(item.get("state")) == Some("done"))
        .count();
    let blocked = items
        .iter()
        .filter_map(Value::as_object)
        .filter(|item| string(item.get("state")) == Some("blocked"))
        .filter_map(|item| {
            let wait = item.get("wait")?.as_object()?;
            let on = string(wait.get("on")).filter(|value| !value.is_empty())?;
            match string(wait.get("ref")).filter(|value| !value.is_empty()) {
                Some(reference) => Some(format!("{on} {}", wait_ref_label(wait, reference))),
                None => Some(on.to_string()),
            }
        })
        .collect::<Vec<_>>();
    fn ask_wait(item: &Map<String, Value>) -> Option<&Map<String, Value>> {
        (string(item.get("state")) == Some("blocked"))
            .then(|| item.get("wait").and_then(Value::as_object))
            .flatten()
            .filter(|wait| string(wait.get("ref")).is_some_and(|r| r.starts_with("ask:")))
    }
    let person_waits = items
        .iter()
        .filter_map(Value::as_object)
        .filter_map(ask_wait)
        .collect::<Vec<_>>();
    let overdue = items
        .iter()
        .filter_map(Value::as_object)
        .filter(|item| string(item.get("state")) != Some("done"))
        .filter(|item| ask_wait(item).is_none())
        .filter(|item| number(item.get("eta_ms")).is_some_and(|eta| eta < now_ms))
        .count();
    // Keep one line per lane; only repeatedly deferred items need their IDs here.
    let mut parts = vec![format!("{id} {title}")];
    if !status.is_empty() {
        parts.push(status.to_string());
    }
    parts.push(format!("items: {done}/{total}"));
    if !blocked.is_empty() {
        let total = blocked.len();
        let folded = fold_identical_waits(&blocked);
        parts.push(format!("{} blocked: {}", total, folded.join(", ")));
    }
    if overdue > 0 {
        parts.push(format!("{overdue} overdue"));
    }
    if !person_waits.is_empty() {
        let oldest = person_waits
            .iter()
            .map(|wait| number(wait.get("since_ms")).unwrap_or(now_ms))
            .min()
            .unwrap_or(now_ms);
        parts.push(format!(
            "{} waiting on the person (oldest {})",
            person_waits.len(),
            coarse_age(now_ms.saturating_sub(oldest))
        ));
    }
    for item in items.iter().filter_map(Value::as_object) {
        if let (Some(id), Some(badge)) = (string(item.get("id")), eta_pushback_badge(item)) {
            let eta = number(item.get("eta_ms"))
                .filter(|_| string(item.get("state")) != Some("done"))
                .map_or_else(String::new, |eta| format!(" eta {}", utc_minute(eta)));
            parts.push(format!("[{id}]{eta} · {badge}"));
        }
    }
    parts.join(" · ")
}

fn compact_state(state: &Map<String, Value>, now_ms: i64) -> String {
    let mut lanes: Vec<(String, Vec<String>)> = Vec::new();
    for block in state
        .get("blocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
    {
        let lane = string(block.get("lane")).unwrap_or_default().to_string();
        let rendered = render_block(block);
        if let Some((_, blocks)) = lanes.iter_mut().find(|(candidate, _)| *candidate == lane) {
            blocks.push(rendered);
        } else {
            lanes.push((lane, vec![rendered]));
        }
    }

    // Agent-authored lanes live in laneBlocks, not in the projection `blocks`
    // array. Digest used to fold only the projection, so a board full of agent
    // lanes read as complete while naming none of them. Compact one line per
    // live lane and count those lanes in the live-block total so the fold and
    // the served clause describe the same board.
    let mut agent_lines: Vec<String> = Vec::new();
    let mut omitted_malformed = 0usize;
    for element in lane_blocks(state) {
        match lane_element(element) {
            LaneElement::Lane(lane) => agent_lines.push(compact_agent_lane(lane, now_ms)),
            LaneElement::Opaque(_) => omitted_malformed += 1,
        }
    }
    let agent_held = agent_lines.len() + omitted_malformed;
    let projection_total = number(state.get("totalBlocks")).unwrap_or_else(|| {
        state
            .get("blocks")
            .and_then(Value::as_array)
            .map_or(0, |blocks| blocks.len() as i64)
    });
    let held = projection_total + agent_held as i64;
    let served_clause = match (
        number(state.get("servedBlocks")),
        number(state.get("totalBlocks")),
    ) {
        (Some(projection_served), Some(_)) => {
            let served = projection_served + agent_lines.len() as i64;
            format!(" (served {served} of {held})")
        }
        _ => String::new(),
    };

    // One line per projection block, prefixed with its lane, then one line per
    // agent lane, then the count. The fold is read by an agent, so it is plain
    // lines rather than a serialized tree.
    let mut output_lines = lanes
        .iter()
        .flat_map(|(lane, blocks)| blocks.iter().map(move |block| format!("{lane}: {block}")))
        .collect::<Vec<_>>();
    output_lines.extend(agent_lines.iter().cloned());
    output_lines.push(format!("{held} live blocks{served_clause}"));
    let mut output = output_lines.join("\n");
    if omitted_malformed > 0 {
        output.push('\n');
        output.push_str(&format!(
            "omitted {omitted_malformed} malformed agent lane{}",
            if omitted_malformed == 1 { "" } else { "s" }
        ));
    }
    output
}

/// An instant as `2026-11-02T10:30Z`, the form board ETAs are written in.
fn utc_minute(ms: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .map(|time| time.format("%Y-%m-%dT%H:%MZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

fn eta_pushback_badge(item: &Map<String, Value>) -> Option<String> {
    let count = number(item.get("eta_pushback_count"))?;
    (count >= 2).then(|| format!("date pushed back {count} times"))
}

pub fn render_waits_on_me<'a>(items: impl IntoIterator<Item = &'a Value>) -> String {
    let mut groups = BTreeMap::<Option<&str>, Vec<String>>::new();
    for item in items {
        let (Some(reference), Some(name), Some(agent), Some(id), Some(text)) = (
            item["wait_ref"].as_str(),
            item["name"].as_str(),
            item["agent_id"].as_str(),
            item["item_id"].as_str(),
            item["text"].as_str(),
        ) else {
            continue;
        };
        let target = reference
            .strip_prefix("item:")
            .and_then(|reference| reference.split_once('/'))
            .map(|(_, item_id)| item_id);
        let text = text.replace(['\r', '\n'], " ");
        let mut line = format!("- {name} [{agent}] {id}: {text}");
        if let Some(eta) = item["eta_ms"].as_i64() {
            line.push_str(&format!(" · eta {}", utc_minute(eta)));
        }
        if item["ref_state"] == "terminal" {
            let label = item["target_item_state"]
                .as_str()
                .map_or_else(|| "DONE".into(), retired_wait_label);
            line.push_str(&format!(" ({label})"));
        }
        groups.entry(target).or_default().push(line);
    }
    if groups.is_empty() {
        return "No open item on another agent's board waits on you.".into();
    }
    let mut lines = Vec::new();
    for (target, group) in groups {
        lines.push(format!("{}:", target.unwrap_or("no item yet")));
        lines.extend(group);
    }
    lines.join("\n")
}

fn coarse_age(delta_ms: i64) -> String {
    let minutes = delta_ms.max(0) / 60_000;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 48 {
        return format!("{hours}h");
    }
    format!("{}d", hours / 24)
}

fn valid_lane(value: &Map<String, Value>) -> bool {
    string(value.get("id")).is_some()
        && string(value.get("title")).is_some()
        && string(value.get("status")).is_some()
        && number(value.get("updated_at_ms")).is_some()
        && value.get("items").and_then(Value::as_array).is_some()
}

enum LaneElement<'a> {
    Lane(&'a Map<String, Value>),
    Opaque(Option<&'a str>),
}

fn lane_element(value: &Value) -> LaneElement<'_> {
    let Some(object) = value.as_object() else {
        return LaneElement::Opaque(None);
    };
    match string(object.get("kind")) {
        Some("lane") => object
            .get("lane")
            .and_then(Value::as_object)
            .filter(|lane| valid_lane(lane))
            .map_or_else(
                || LaneElement::Opaque(string(object.get("id"))),
                LaneElement::Lane,
            ),
        Some("opaque") => LaneElement::Opaque(string(object.get("id"))),
        _ if valid_lane(object) => LaneElement::Lane(object),
        _ => LaneElement::Opaque(string(object.get("id"))),
    }
}

fn wait_on_label(wait: &Map<String, Value>) -> &str {
    string(wait.get("display_name"))
        .or_else(|| string(wait.get("sender")))
        .or_else(|| string(wait.get("on")))
        .unwrap_or_default()
}

fn wait_ref_label(wait: &Map<String, Value>, reference: &str) -> String {
    let target = wait
        .get("target_item")
        .filter(|_| reference.starts_with("item:"));
    let Some((target, state)) = target.and_then(|target| Some((target, target["state"].as_str()?)))
    else {
        return reference.to_owned();
    };
    match number(target.get("eta_ms")) {
        Some(ms) => format!("{reference} ({state}, ETA {})", utc_minute(ms)),
        None if wait.get("root").is_some_and(|root| root["ask"].is_object()) => {
            format!("{reference} ({state})")
        }
        None => format!("{reference} ({state}, no ETA)"),
    }
}

/// The reference as short as it still works in a call: another agent's item by its own id.
/// A flow's id is only needed to end it, and the lane view has it.
fn brief_wait_ref(wait: &Map<String, Value>, reference: &str) -> String {
    if reference.starts_with("flow:") {
        return String::new();
    }
    let Some((_, id)) = reference
        .strip_prefix("item:")
        .and_then(|item| item.split_once('/'))
    else {
        return reference.to_owned();
    };
    match string(
        wait.get("target_item")
            .and_then(|target| target.get("state")),
    ) {
        Some(state) => format!("{id} ({state})"),
        None => id.to_owned(),
    }
}

/// Where an item wait's chain really ends, after other agents' items: the reader acts
/// on the end (often a question to the person), not on the first agent it names.
fn render_wait_root(root: &Map<String, Value>, now_ms: i64) -> String {
    let age = |at: Option<i64>| coarse_age(now_ms.saturating_sub(at.unwrap_or(now_ms)));
    if let Some(ask) = root.get("ask").and_then(Value::as_object) {
        let question = prefrontal_core::wakes::render::truncate_wake_question(
            string(ask.get("question")).unwrap_or_default(),
        );
        return format!(
            " · ends at {}, the person's question (asked {} ago): \"{question}\"",
            string(root.get("ref")).unwrap_or_default(),
            age(number(ask.get("asked_at_ms")))
        );
    }
    let reference = string(root.get("ref")).unwrap_or_default();
    if let Some(state) = string(root.get("target_item_state")) {
        return format!(" · ends at {reference} ({})", retired_wait_label(state));
    }
    match string(root.get("kind")) {
        Some("ended") => format!(" · ends at {reference} (ended)"),
        Some("unresolved") => format!(" · ends at {reference} (unresolved)"),
        _ => format!(
            " · ends at {reference} ({} ago)",
            age(number(root.get("since_ms")))
        ),
    }
}

fn retired_wait_label(state: &str) -> String {
    format!("lane retired, item not done: {state}")
}

fn terminal_word(reference: Option<&str>, ref_end: Option<&str>) -> &'static str {
    if ref_end == Some("removed") {
        return "REMOVED";
    }
    match reference {
        Some(value) if value.starts_with("ask:") => "ANSWERED",
        Some(value) if value.starts_with("work:") => match ref_end {
            Some("settled") => "SETTLED",
            Some("delivered") => "DELIVERED",
            Some("cancelled") => "CANCELLED",
            _ => "ENDED",
        },
        _ => "DONE",
    }
}

/// `brief` is the whole-board view, which a Fonso reads often: what is open, when it is due
/// and what it waits for. Follow-ups, histories and full references stand in the lane view.
fn render_lane_item(item: &Map<String, Value>, now_ms: i64, brief: bool) -> String {
    let state = string(item.get("state")).unwrap_or_default();
    let glyph = match state {
        "done" => "✓",
        "active" => "▶",
        "blocked" => "⏸",
        _ => "·",
    };
    let mut line = format!("  {glyph} {}", string(item.get("text")).unwrap_or_default());
    if let Some(id) = string(item.get("id")) {
        line.push_str(&format!(" [{id}]"));
    }
    if state == "pending" {
        line.push_str(" (pending)");
    }
    // A done item's due time and last change no longer steer anything, so only
    // open items carry them, as readable times rather than epoch milliseconds.
    if state != "done" {
        if let Some(eta) = number(item.get("eta_ms")) {
            let relative = if eta < now_ms {
                format!("overdue {}", coarse_age(now_ms.saturating_sub(eta)))
            } else {
                format!("in {}", coarse_age(eta.saturating_sub(now_ms)))
            };
            if brief {
                let due = if eta < now_ms { "" } else { "due " };
                line.push_str(&format!(" · {due}{relative}"));
            } else {
                line.push_str(&format!(" · eta {} ({relative})", utc_minute(eta)));
            }
            if !brief && string(item.get("eta_source")) == Some("wait") {
                line.push_str(" · set by its wait");
            }
        }
    }
    if let Some(badge) = eta_pushback_badge(item).filter(|_| !brief) {
        line.push_str(&format!(" · {badge}"));
    }
    if let Some(changed) = number(item.get("changed_at_ms")).filter(|_| !brief && state != "done") {
        line.push_str(&format!(
            " · changed {} ago",
            coarse_age(now_ms.saturating_sub(changed))
        ));
    }
    if let Some(follow_up) = string(item.get("follow_up")).filter(|_| !brief) {
        line.push_str(&format!(" · follow_up: {follow_up}"));
    }
    if let Some(note_ref) = string(item.get("note_ref")).filter(|_| !brief) {
        line.push_str(&format!(" · note_ref: {note_ref}"));
    }
    let Some(wait) = item.get("wait").and_then(Value::as_object) else {
        return line;
    };
    let via = wait
        .get("via")
        .and_then(|via| string(via.get("text")))
        // The wait shown is the blocker at the end of a chain of the owner's
        // own items; name the item the chain starts through.
        .map(|text| format!(" · through your item \"{text}\""))
        .unwrap_or_default();
    let target_item_state = string(wait.get("target_item_state"));
    if let Some(reason) =
        string(wait.get("declined_reason")).filter(|_| target_item_state.is_none())
    {
        let peer = string(wait.get("display_name"))
            .or_else(|| string(wait.get("declined_by")))
            .unwrap_or_else(|| wait_on_label(wait));
        line.push_str(&format!(" · {peer} declined: {reason}"));
        line.push_str(&via);
        return line;
    }
    let reference = string(wait.get("ref"));
    line.push_str(&format!(" wait: {}", wait_on_label(wait)));
    if let Some(reference) = reference {
        let label = if brief {
            brief_wait_ref(wait, reference)
        } else {
            wait_ref_label(wait, reference)
        };
        if !label.is_empty() {
            line.push(' ');
            line.push_str(&label);
        }
    }
    if !brief {
        line.push(' ');
        line.push_str(&coarse_age(
            now_ms.saturating_sub(number(wait.get("since_ms")).unwrap_or(now_ms)),
        ));
    }
    let terminal_label = || {
        target_item_state.map_or_else(
            || terminal_word(reference, string(wait.get("ref_end"))).into(),
            retired_wait_label,
        )
    };
    match string(wait.get("ref_state")) {
        Some("terminal") => match number(wait.get("ref_terminal_at_ms")) {
            Some(terminal_at) => line.push_str(&format!(
                " ({} {} ago)",
                terminal_label(),
                coarse_age(now_ms.saturating_sub(terminal_at))
            )),
            None => line.push_str(&format!(" ({})", terminal_label())),
        },
        Some("unknown") => line.push_str(" (unresolved)"),
        _ => {}
    }
    if let Some(root) = wait.get("root").and_then(Value::as_object) {
        line.push_str(&render_wait_root(root, now_ms));
    }
    if let Some(resolution) = string(wait.get("resolution")) {
        let label = match resolution {
            "met" => "met",
            "failed" => "failed",
            "ended_without_resolving" => "ended without resolving",
            _ => resolution,
        };
        line.push_str(&format!(" · {label}"));
        if let Some(note) = string(wait.get("resolution_note")) {
            line.push_str(&format!(": {note}"));
        }
    }
    line.push_str(&via);
    line
}

fn render_lane_header(lane: &Map<String, Value>, now_ms: i64, brief: bool) -> String {
    let mut line = format!(
        "[{}] ({}) {}",
        string(lane.get("title")).unwrap_or_default(),
        string(lane.get("id")).unwrap_or_default(),
        string(lane.get("status")).unwrap_or_default(),
    );
    if !brief {
        let updated_at = number(lane.get("updated_at_ms")).unwrap_or(now_ms);
        line.push_str(&format!(
            " (upd {})",
            coarse_age(now_ms.saturating_sub(updated_at))
        ));
    }
    line
}

/// A whole-board show (`brief`) folds each lane's done items into one count line and
/// prints each open item without its follow-up, since a long board otherwise fills the
/// reply; the board's footer says once how to see them. A lane show lists everything.
fn render_lane(lane: &Map<String, Value>, now_ms: i64, brief: bool) -> Vec<String> {
    let mut lines = vec![render_lane_header(lane, now_ms, brief)];
    let mut done = 0usize;
    for item in lane
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
    {
        if brief && string(item.get("state")) == Some("done") {
            done += 1;
            continue;
        }
        lines.push(render_lane_item(item, now_ms, brief));
    }
    if done > 0 {
        lines.push(format!("  ✓ {done} done"));
    }
    let attached = lane
        .get("attached")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .map(|entry| {
            format!(
                "{} ({})",
                string(entry.get("id")).unwrap_or_default(),
                string(entry.get("status")).unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    if !attached.is_empty() {
        lines.push(format!("  attached: {attached}"));
    }
    lines
}

fn lane_blocks(state: &Map<String, Value>) -> impl Iterator<Item = &Value> {
    state
        .get("laneBlocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

/// The lanes a show names, or none for the whole board. A blank string has
/// always meant the whole board. A list has no such meaning for an empty list
/// or a blank entry, so it refuses them.
fn lane_selectors(args: &Map<String, Value>) -> Result<Vec<&str>, RenderError> {
    match args.get("lane") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(selector)) => Ok(Some(selector.trim())
            .filter(|selector| !selector.is_empty())
            .into_iter()
            .collect()),
        Some(Value::Array(selectors)) if (1..=MAX_SHOWN_LANES).contains(&selectors.len()) => {
            selectors
                .iter()
                .map(|selector| {
                    let selector = selector.as_str()?.trim();
                    (!selector.is_empty()).then_some(selector)
                })
                .collect::<Option<_>>()
                .ok_or_else(invalid_lane_selector)
        }
        Some(_) => Err(invalid_lane_selector()),
    }
}

fn invalid_lane_selector() -> RenderError {
    RenderError::invalid(format!(
        "lane must be one lane's exact title or id, or a list of 1 to {MAX_SHOWN_LANES} of them."
    ))
}

/// Renders the named lanes in board order, each once even when both its title
/// and its id name it. When any name matches no lane, nothing is rendered, so
/// a caller never takes a part of its list for the whole.
fn render_selected_lanes(
    state: &Map<String, Value>,
    selectors: &[&str],
    render: impl Fn(&Map<String, Value>) -> String,
) -> String {
    let lanes: Vec<_> = lane_blocks(state)
        .filter_map(|element| match lane_element(element) {
            LaneElement::Lane(lane) => Some(lane),
            LaneElement::Opaque(_) => None,
        })
        .collect();
    let mut selected = BTreeSet::new();
    let mut unknown = Vec::new();
    for selector in selectors {
        let position = lanes.iter().position(|lane| {
            string(lane.get("title")) == Some(selector) || string(lane.get("id")) == Some(selector)
        });
        match position {
            Some(position) => {
                selected.insert(position);
            }
            None => unknown.push(format!("\"{selector}\"")),
        }
    }
    if unknown.is_empty() {
        return selected
            .into_iter()
            .map(|position| render(lanes[position]))
            .collect::<Vec<_>>()
            .join("\n");
    }
    let mut refusal = format!("Error: no live lane matches {}.", unknown.join(", "));
    if !lanes.is_empty() {
        let titles: Vec<_> = lanes
            .iter()
            .filter_map(|lane| string(lane.get("title")))
            .map(|title| format!("\"{title}\""))
            .collect();
        refusal.push_str(&format!(
            " The board has these lanes: {}.",
            titles.join(", ")
        ));
    }
    refusal
}

fn status_main_text(state: &Map<String, Value>) -> &str {
    let Some(block) = state
        .get("blocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .find(|block| string(block.get("blockId")) == Some("status.main"))
    else {
        return "-";
    };
    block
        .get("props")
        .and_then(Value::as_object)
        .and_then(|props| truthy_string(props.get("text")))
        .or_else(|| {
            block
                .get("digest")
                .and_then(Value::as_object)
                .and_then(|digest| string(digest.get("title")))
        })
        .unwrap_or("-")
}

fn asks_summary(state: &Map<String, Value>, now_ms: i64) -> String {
    let open = state
        .get("blocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .filter(|block| {
            if string(block.get("lane")) != Some("asks") {
                return false;
            }
            let status = block
                .get("props")
                .and_then(Value::as_object)
                .and_then(|props| props.get("status"));
            status.is_none() || string(status) == Some("pending")
        })
        .collect::<Vec<_>>();
    if open.is_empty() {
        return "ASKS: 0 open".to_string();
    }
    let entries = open
        .iter()
        .map(|block| {
            let props = block.get("props").and_then(Value::as_object);
            let id = props
                .and_then(|value| string(value.get("requestId")))
                .map(str::to_string)
                .unwrap_or_else(|| {
                    string(block.get("blockId"))
                        .unwrap_or_default()
                        .strip_prefix("ask-")
                        .unwrap_or_else(|| string(block.get("blockId")).unwrap_or_default())
                        .to_string()
                });
            let asked_at = props
                .and_then(|value| number(value.get("askedAt")))
                .or_else(|| number(block.get("updatedAtMs")));
            asked_at.map_or(id.clone(), |asked_at| {
                format!("{id}, {}", coarse_age(now_ms.saturating_sub(asked_at)))
            })
        })
        .collect::<Vec<_>>();
    format!("ASKS: {} open ({})", open.len(), entries.join(", "))
}

fn work_summary(state: &Map<String, Value>) -> String {
    if let Some(summary) = state.get("workSummary").and_then(Value::as_object) {
        let running = number(summary.get("running")).unwrap_or_default().max(0);
        let awaiting_settle = number(summary.get("awaitingSettle"))
            .unwrap_or_default()
            .max(0);
        return format!("WORK: {running} running, {awaiting_settle} awaiting settle");
    }
    let statuses = state
        .get("blocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .filter(|block| string(block.get("lane")) == Some("work"))
        .filter_map(|block| {
            block
                .get("props")
                .and_then(Value::as_object)
                .and_then(|props| string(props.get("status")))
        })
        .collect::<Vec<_>>();
    let running = statuses
        .iter()
        .filter(|status| **status == "in_progress")
        .count();
    let awaiting_settle = statuses.iter().filter(|status| **status == "done").count();
    format!("WORK: {running} running, {awaiting_settle} awaiting settle")
}

/// Heads the folded lanes in the agent's board view. The phone and desktop fold
/// the same lanes into their own "Later" group.
const LATER_HEADING: &str =
    "LATER (every open item waits on a date more than a day away; show the lane to see it):";

fn later_lane_date(lane: &Map<String, Value>, now_ms: i64) -> Option<i64> {
    let mut earliest: Option<i64> = None;
    for item in lane.get("items")?.as_array()? {
        let item = item.as_object()?;
        if string(item.get("state")) == Some("done") {
            continue;
        }
        let eta = number(item.get("eta_ms"))?;
        if string(item.get("state")) != Some("blocked")
            || string(item.get("eta_source")) != Some("wait")
            || eta.saturating_sub(now_ms) <= 24 * 60 * 60 * 1000
        {
            return None;
        }
        earliest = Some(earliest.map_or(eta, |at| at.min(eta)));
    }
    earliest
}

fn render_board_show(state: &Map<String, Value>, now_ms: i64) -> String {
    let mut live_count = 0usize;
    let mut oldest: Option<i64> = None;
    for element in lane_blocks(state) {
        if let LaneElement::Lane(lane) = lane_element(element) {
            live_count += 1;
            if let Some(updated_at) = number(lane.get("updated_at_ms")) {
                oldest = Some(oldest.map_or(updated_at, |value| value.min(updated_at)));
            }
        }
    }
    let mut lines = vec![oldest.map_or_else(
        || "LANES (0 live)".to_string(),
        |oldest| {
            format!(
                "LANES ({live_count} live, oldest update {})",
                coarse_age(now_ms.saturating_sub(oldest))
            )
        },
    )];
    let mut later = Vec::new();
    for element in lane_blocks(state) {
        match lane_element(element) {
            LaneElement::Lane(lane) => {
                if let Some(date) = later_lane_date(lane, now_ms) {
                    later.push(format!(
                        "{} · next date {}",
                        string(lane.get("title")).unwrap_or_default(),
                        utc_minute(date)
                    ));
                } else {
                    lines.extend(render_lane(lane, now_ms, true));
                }
            }
            LaneElement::Opaque(id) => {
                lines.push(format!("[?] malformed lane {}", id.unwrap_or("unknown")))
            }
        }
    }
    if !later.is_empty() {
        lines.push(LATER_HEADING.to_string());
        lines.extend(later);
    }
    if live_count > 0 {
        lines.push(
            "board(show, lane=\"<lane id>\") lists a lane's done items and follow-ups.".to_string(),
        );
    }
    lines.push(format!("STATUS: {}", status_main_text(state)));
    if let Some(paused) = state.get("pausedWorkers").and_then(Value::as_array) {
        for worker in paused {
            if let (Some(id), Some(status)) = (
                worker.get("id").and_then(Value::as_str),
                worker.get("status").and_then(Value::as_str),
            ) {
                lines.push(format!("{id}: {status}"));
            }
        }
    }
    lines.push(format!(
        "{}   {}",
        asks_summary(state, now_ms),
        work_summary(state)
    ));
    lines.join("\n")
}

fn quoted(text: &str) -> String {
    serde_json::to_string(text).expect("a JSON string always serializes")
}

/// Names one update op the way the agent wrote it: the op verb plus the block,
/// lane, or item it targeted. The request op supplies titles and item names;
/// the applied result supplies the id the module assigned.
fn operation_label(result: &Map<String, Value>, operations: &[Value]) -> String {
    let operation_name = string(result.get("op")).unwrap_or_default();
    let request = number(result.get("index"))
        .and_then(|value| usize::try_from(value).ok())
        .and_then(|index| operations.get(index))
        .and_then(Value::as_object);
    let applied_id = result
        .get("result")
        .and_then(Value::as_object)
        .and_then(|applied| truthy_string(applied.get("blockId")));
    let request_string =
        |key: &str| request.and_then(|operation| truthy_string(operation.get(key)));
    match operation_name {
        "post" | "retire" => match applied_id.or_else(|| request_string("blockId")) {
            Some(block_id) => format!("{operation_name} {block_id}"),
            None => operation_name.to_string(),
        },
        "lane" => {
            let lane = request
                .and_then(|operation| operation.get("lane"))
                .and_then(Value::as_object);
            let title = lane.and_then(|lane| truthy_string(lane.get("title")));
            let id = applied_id.or_else(|| lane.and_then(|lane| truthy_string(lane.get("id"))));
            match (title, id) {
                (Some(title), Some(id)) => format!("lane {} ({id})", quoted(title)),
                (Some(title), None) => format!("lane {}", quoted(title)),
                (None, Some(id)) => format!("lane {id}"),
                (None, None) => "lane".to_string(),
            }
        }
        "item" => {
            let mut label = match request_string("item") {
                Some(item) => format!("item {}", quoted(item)),
                None => "item".to_string(),
            };
            if let Some(lane) = request_string("lane") {
                label.push_str(&format!(" in lane {}", quoted(lane)));
            }
            if let Some(state) = request_string("state") {
                label.push_str(&format!(" set to {state}"));
            }
            label
        }
        "add_item" => {
            let text = request
                .and_then(|operation| operation.get("item"))
                .and_then(Value::as_object)
                .and_then(|item| truthy_string(item.get("text")));
            let mut label = match text {
                Some(text) => format!("add_item {}", quoted(text)),
                None => "add_item".to_string(),
            };
            if let Some(lane) = request_string("lane") {
                label.push_str(&format!(" in lane {}", quoted(lane)));
            }
            let added_id = result
                .get("result")
                .and_then(|applied| applied.pointer("/item/id"))
                .and_then(Value::as_str);
            if let Some(id) = added_id {
                label.push_str(&format!(" ({id})"));
            }
            label
        }
        "retire_lane" => match request_string("id").or(applied_id) {
            Some(id) => format!("retire_lane {id}"),
            None => match request_string("title") {
                Some(title) => format!("retire_lane {}", quoted(title)),
                None => "retire_lane".to_string(),
            },
        },
        other => other.to_string(),
    }
}

/// A length refusal ("lane.status is 141 characters; the cap is 140") reads as
/// "lane.status 141 chars, cap 140"; any other refusal message is kept as sent.
fn refusal_reason(message: &str) -> String {
    let shortened = message.split_once(" is ").and_then(|(field, rest)| {
        let (length, cap) = rest.split_once(" characters; the cap is ")?;
        (!field.contains(' ')
            && length.chars().all(|c| c.is_ascii_digit())
            && cap.chars().all(|c| c.is_ascii_digit()))
        .then(|| format!("{field} {length} chars, cap {cap}"))
    });
    shortened.unwrap_or_else(|| message.to_string())
}

fn render_board_update(outcome: &Map<String, Value>, operations: &[Value]) -> String {
    let results = outcome
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let entries = results
        .iter()
        .filter_map(Value::as_object)
        .collect::<Vec<_>>();
    let refused = entries
        .iter()
        .filter(|result| result.contains_key("refused"))
        .count();
    // Acknowledgements stay in request order, while each changed lane's final
    // items are shown once after the acknowledgements. Sequence numbers,
    // revisions and supersession flags are store bookkeeping the agent never
    // acts on, so they are left out.
    let mut lines = Vec::new();
    let mut seen_notes = std::collections::HashSet::new();
    let mut touched_lanes: Vec<(String, Vec<String>)> = Vec::new();
    if refused > 0 && refused == entries.len() {
        lines.push("no ops applied".to_string());
    }
    for result in &entries {
        let label = operation_label(result, operations);
        match result.get("refused") {
            Some(refusal) => {
                let message = refusal
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("no reason given");
                let index = number(result.get("index")).unwrap_or(0);
                lines.push(format!(
                    "op {index} refused: {label} ({})",
                    refusal_reason(message)
                ));
            }
            None => {
                let result_value = result.get("result").and_then(Value::as_object);
                if let Some(note) = result_value.and_then(|value| string(value.get("note"))) {
                    for line in note.lines() {
                        if seen_notes.insert(line) {
                            lines.push(line.to_string());
                        }
                    }
                }
                let operation = string(result.get("op")).unwrap_or_default();
                let block_id = result_value.and_then(|value| truthy_string(value.get("blockId")));
                let item_values = result_value
                    .and_then(|value| value.get("items"))
                    .and_then(Value::as_array);

                if operation == "item" {
                    if let Some(acknowledgement) = item_update_ack(result, operations) {
                        lines.push(format!("ok: {acknowledgement}"));
                    } else {
                        lines.push(format!("ok: {label}"));
                    }
                } else {
                    lines.push(format!("ok: {label}"));
                }

                // Only a lane op can mint or drop item ids the caller hasn't seen. An item
                // op names its item, and an add_item ack carries the new id, so listing
                // the whole lane after them only repeats what the caller already has.
                // A lane op that sends no items or drops changes only the lane
                // itself, so its "ok: lane" acknowledgement is enough.
                let lane_has_items = number(result.get("index"))
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| operations.get(index))
                    .and_then(|op| op.get("lane"))
                    .is_some_and(|lane| lane.get("items").is_some() || lane.get("drop").is_some());
                if operation == "lane" && lane_has_items {
                    if let (Some(block_id), Some(item_values)) = (block_id, item_values) {
                        let items = item_values
                            .iter()
                            .filter_map(|item| {
                                Some(format!(
                                    "  {} [{}]",
                                    item.get("text")?.as_str()?,
                                    item.get("id")?.as_str()?
                                ))
                            })
                            .collect::<Vec<_>>();
                        if let Some((_, current_items)) = touched_lanes
                            .iter_mut()
                            .find(|(touched_id, _)| touched_id == block_id)
                        {
                            *current_items = items;
                        } else {
                            touched_lanes.push((block_id.to_string(), items));
                        }
                    }
                }
            }
        }
    }
    for (block_id, items) in touched_lanes {
        lines.push(format!("lane {block_id} items:"));
        lines.extend(items);
    }
    if lines.is_empty() {
        lines.push("no ops applied".to_string());
    }
    lines.join("\n")
}

fn item_update_ack(result: &Map<String, Value>, operations: &[Value]) -> Option<String> {
    let operation = number(result.get("index"))
        .and_then(|value| usize::try_from(value).ok())
        .and_then(|index| operations.get(index))
        .and_then(Value::as_object)?;
    let selector = truthy_string(operation.get("item"))?;
    let lane_id = result.get("result")?.get("blockId")?.as_str()?;
    let items = result.get("result")?.get("items")?.as_array()?;
    let normalized_selector = prefrontal_core_store::normalize_lane_item_text(selector);
    let item_id = items
        .iter()
        .find(|item| {
            item.get("text")
                .and_then(Value::as_str)
                .is_some_and(|text| {
                    prefrontal_core_store::normalize_lane_item_text(text) == normalized_selector
                })
        })
        .or_else(|| {
            items
                .iter()
                .find(|item| item.get("id").and_then(Value::as_str) == Some(selector))
        })?
        .get("id")?
        .as_str()?;
    let state = truthy_string(operation.get("state"))?;
    Some(format!("item {item_id} in lane {lane_id} set to {state}"))
}

/// `board(show, ops=[{op:"detail"}])`: each requested block as a short block
/// of lines (identity, update age, digest, props, revision history), then the
/// ids that matched nothing.
fn render_detail(detail: &Value, now_ms: i64) -> String {
    let Some(detail) = detail.as_object() else {
        return readable_lines(detail, 0).join("\n");
    };
    let mut lines = Vec::new();
    for block in detail
        .get("blocks")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
    {
        let block_id = string(block.get("blockId")).unwrap_or("?");
        let mut header = vec![format!("block {block_id}")];
        for key in ["kind", "lane"] {
            if let Some(value) = truthy_string(block.get(key)) {
                header.push(format!("{key} {value}"));
            }
        }
        if let Some(revision) = number(block.get("rev")) {
            header.push(format!("rev {revision}"));
        }
        if block.get("retired").and_then(Value::as_bool) == Some(true) {
            header.push("retired".to_string());
        }
        lines.push(header.join(" · "));
        if let Some(updated_at) = number(block.get("updated_at_ms")).filter(|value| *value > 0) {
            lines.push(format!(
                "  updated: {} ago",
                coarse_age(now_ms.saturating_sub(updated_at))
            ));
        }
        let digest = digest_line(block, true);
        if !digest.is_empty() && digest != block_id {
            lines.push(format!("  digest: {digest}"));
        }
        match block.get("props") {
            Some(Value::Object(props)) if !props.is_empty() => {
                lines.push("  props:".to_string());
                lines.extend(readable_lines(&Value::Object(props.clone()), 2));
            }
            _ => lines.push("  props: none".to_string()),
        }
        if let Some(history) = block
            .get("revisionLineage")
            .and_then(Value::as_array)
            .and_then(|lineage| compact_history_line(lineage))
        {
            lines.push(history);
        }
    }
    let missing = detail
        .get("missing")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        lines.push(format!("no live block: {}", missing.join(", ")));
    }
    if lines.is_empty() {
        lines.push("no blocks matched".to_string());
    }
    lines.join("\n")
}

/// A much-edited block would otherwise list every revision, which fills the
/// reply without saying anything new. Consecutive revision numbers fold into
/// ranges under one `rev` prefix, while entries without a number or marked
/// retired keep their existing text after the ranges so no marker is lost.
fn compact_history_line(lineage: &[Value]) -> Option<String> {
    let mut numeric: Vec<i64> = Vec::new();
    let mut rest: Vec<String> = Vec::new();
    for revision in lineage.iter().filter_map(Value::as_object) {
        let retired = revision.get("retired").and_then(Value::as_bool) == Some(true);
        match (number(revision.get("rev")), retired) {
            (Some(rev), false) => numeric.push(rev),
            (Some(rev), true) => rest.push(format!("rev {rev} (retired)")),
            (None, true) => rest.push("post (retired)".to_string()),
            (None, false) => rest.push("post".to_string()),
        }
    }
    let total = numeric.len() + rest.len();
    if total == 0 {
        return None;
    }
    numeric.sort_unstable();
    numeric.dedup();
    let mut ranges: Vec<String> = Vec::new();
    let mut numbers = numeric.into_iter();
    if let Some(first) = numbers.next() {
        let (mut start, mut end) = (first, first);
        for rev in numbers {
            if rev == end + 1 {
                end = rev;
            } else {
                ranges.push(if start == end {
                    start.to_string()
                } else {
                    format!("{start}-{end}")
                });
                start = rev;
                end = rev;
            }
        }
        ranges.push(if start == end {
            start.to_string()
        } else {
            format!("{start}-{end}")
        });
    }
    let has_ranges = !ranges.is_empty();
    ranges.extend(rest);
    let list = ranges.join(", ");
    let body = if has_ranges {
        format!("rev {list}")
    } else {
        list
    };
    let noun = if total == 1 { "revision" } else { "revisions" };
    Some(format!("  history: {body} ({total} {noun})"))
}

fn readable_scalar(value: &Value) -> String {
    match value {
        Value::Null => "-".to_string(),
        Value::String(text) => text.clone(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::Array(_) | Value::Object(_) => String::new(),
    }
}

/// Any JSON value as indented `key: value` lines: nested objects indent one
/// level under their key, lists of plain values join with commas, and lists of
/// objects become `-` entries. Block props are free-form, so this is the
/// fallback for whatever an agent posted.
fn readable_lines(value: &Value, depth: usize) -> Vec<String> {
    let indent = "  ".repeat(depth);
    match value {
        Value::Object(object) => {
            let mut lines = Vec::new();
            for (key, entry) in object {
                match entry {
                    Value::Object(nested) if nested.is_empty() => {
                        lines.push(format!("{indent}{key}: none"))
                    }
                    Value::Object(_) => {
                        lines.push(format!("{indent}{key}:"));
                        lines.extend(readable_lines(entry, depth + 1));
                    }
                    Value::Array(values) if values.is_empty() => {
                        lines.push(format!("{indent}{key}: none"))
                    }
                    Value::Array(values)
                        if values
                            .iter()
                            .all(|item| !item.is_object() && !item.is_array()) =>
                    {
                        lines.push(format!(
                            "{indent}{key}: {}",
                            values
                                .iter()
                                .map(readable_scalar)
                                .collect::<Vec<_>>()
                                .join(", ")
                        ))
                    }
                    Value::Array(_) => {
                        lines.push(format!("{indent}{key}:"));
                        lines.extend(readable_lines(entry, depth + 1));
                    }
                    scalar => lines.push(format!("{indent}{key}: {}", readable_scalar(scalar))),
                }
            }
            lines
        }
        Value::Array(values) => values
            .iter()
            .flat_map(|item| {
                let nested = readable_lines(item, depth + 1);
                let mut lines = Vec::new();
                match nested.split_first() {
                    Some((first, rest)) if item.is_object() || item.is_array() => {
                        lines.push(format!("{indent}- {}", first.trim_start()));
                        lines.extend(rest.iter().cloned());
                    }
                    _ => lines.push(format!("{indent}- {}", readable_scalar(item))),
                }
                lines
            })
            .collect(),
        scalar => vec![format!("{indent}{}", readable_scalar(scalar))],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn show_lane(state: &Map<String, Value>, lane: &str, now_ms: i64) -> String {
        render_selected_lanes(state, &[lane], |lane| {
            render_lane(lane, now_ms, false).join("\n")
        })
    }

    #[test]
    fn board_waits_on_me_renders_one_line_per_wait_under_its_target() {
        let items = [
            serde_json::json!({"agent_id":"ag_a","name":"A","item_id":"it_1","text":"Run\nchecks","wait_ref":"item:ag_me/it_ship","eta_ms":180_000}),
            serde_json::json!({"agent_id":"ag_b","name":"B","item_id":"it_2","text":"Get an answer","wait_ref":"peer:ag_me"}),
            serde_json::json!({"agent_id":"ag_b","name":"B","item_id":"it_3","text":"Review copy","wait_ref":"item:ag_me/it_review"}),
            serde_json::json!({"agent_id":"ag_b","name":"B","item_id":"it_4","text":"Publish","wait_ref":"item:ag_me/it_ship"}),
        ];
        assert_eq!(
            render_waits_on_me(&items),
            "no item yet:\n- B [ag_b] it_2: Get an answer\nit_review:\n- B [ag_b] it_3: Review copy\nit_ship:\n- A [ag_a] it_1: Run checks · eta 1970-01-01T00:03Z\n- B [ag_b] it_4: Publish",
        );
    }

    #[test]
    fn due_source_and_ignored_eta_note_reach_board_render() {
        let item =
            serde_json::json!({"text":"Ship","state":"blocked","eta_ms":1000,"eta_source":"wait"});
        assert!(
            render_lane_item(item.as_object().unwrap(), 0, false).contains(" · set by its wait")
        );
        let outcome =
            serde_json::json!({"results":[{"op":"item","index":0,"result":{"note":"The note."}}]});
        assert!(render_board_update(outcome.as_object().unwrap(), &[]).contains("The note."));
    }

    #[test]
    fn board_update_prints_each_distinct_note_once() {
        let outcome = serde_json::json!({"results":[
            {"op":"item","index":0,"result":{"note":"wait note\ncap note"}},
            {"op":"item","index":1,"result":{"note":"wait note\nother note"}},
            {"op":"item","index":2,"result":{"note":"wait note\ncap note"}},
            {"op":"item","index":3,"refused":{"message":"not allowed"}}
        ]});
        let rendered = render_board_update(outcome.as_object().unwrap(), &[]);
        for note in ["wait note", "cap note", "other note"] {
            assert_eq!(rendered.matches(note).count(), 1, "{rendered}");
        }
        assert_eq!(rendered.matches("ok:").count(), 3, "{rendered}");
        assert!(rendered.contains("op 3 refused:"), "{rendered}");
    }

    #[test]
    fn board_item_wait_target_state_and_eta_in_lane_and_digest() {
        for (target, expected) in [
            (serde_json::json!({"state":"active"}), "active, no ETA"),
            (
                serde_json::json!({"state":"blocked","eta_ms":180_000}),
                "blocked, ETA 1970-01-01T00:03Z",
            ),
        ] {
            let state = serde_json::json!({"laneBlocks":[{
                "id":"lane","title":"Waiting","status":"open","updated_at_ms":0,
                "items":[{"text":"Ship","state":"blocked","wait":{
                    "on":"Peer","ref":"item:ag_peer/it_target","since_ms":0,"target_item":target
                }}]
            }]});
            let state = state.as_object().unwrap();
            let expected = format!("item:ag_peer/it_target ({expected})");
            for text in [show_lane(state, "lane", 0), compact_state(state, 0)] {
                assert!(text.contains(&expected), "{text}");
            }
        }
    }

    #[test]
    fn later_lanes_fold_after_open_lanes_and_selected_lane_stays_full() {
        let now = 1_700_000_000_000_i64;
        let state = serde_json::json!({"laneBlocks":[
            {"id":"far","title":"Far lane","status":"Waiting","updated_at_ms":1,"items":[
                {"text":"Far second","state":"blocked","eta_source":"wait","eta_ms":now + 3 * 86_400_000},
                {"text":"Far first","state":"blocked","eta_source":"wait","eta_ms":now + 2 * 86_400_000},
                {"text":"Already done","state":"done"}
            ]},
            {"id":"near","title":"Near lane","status":"Waiting","updated_at_ms":1,"items":[{"text":"Soon","state":"blocked","eta_source":"wait","eta_ms":now + 3_600_000}]}
        ]});
        let state = state.as_object().unwrap();
        let text = render_board_show(state, now);
        assert!(!text.contains("Far first"), "{text}");
        assert!(!text.contains("Already done"), "{text}");
        assert!(
            text.contains("Far lane · next date 2023-11-16T22:13Z"),
            "{text}"
        );
        assert!(text.find("Near lane").unwrap() < text.find(LATER_HEADING).unwrap());
        let selected = show_lane(state, "far", now);
        assert!(selected.contains("Far first"), "{selected}");
        assert!(selected.contains("Already done"), "{selected}");
        assert!(!selected.contains(LATER_HEADING));
        let unfolded = render_board_show(state, now + 86_400_000);
        assert!(unfolded.contains("Far first"), "{unfolded}");
        assert!(!unfolded.contains(LATER_HEADING));
    }

    #[test]
    fn later_lane_requires_every_open_item_to_be_far_and_wait_derived() {
        let far = serde_json::json!({"text":"Date","state":"blocked","eta_source":"wait","eta_ms":86_400_001});
        for other in [
            serde_json::json!({"state":"pending","eta_source":"wait","eta_ms":99_000_000}),
            serde_json::json!({"state":"active","eta_source":"wait","eta_ms":99_000_000}),
            serde_json::json!({"state":"blocked","eta_source":"manual","eta_ms":99_000_000}),
            serde_json::json!({"state":"blocked","eta_source":"wait","eta_ms":86_400_000}),
            serde_json::json!({"state":"blocked","eta_source":"wait"}),
            serde_json::json!({"state":"blocked","eta_source":"wait","eta_ms":0}),
        ] {
            let state = serde_json::json!({"laneBlocks":[{"id":"lane","title":"Mixed","status":"Waiting","updated_at_ms":1,"items":[far.clone(),other]}]});
            let text = render_board_show(state.as_object().unwrap(), 0);
            assert!(text.contains("Date"), "{text}");
            assert!(!text.contains(LATER_HEADING), "{text}");
        }
        for items in [serde_json::json!([]), serde_json::json!([{"state":"done"}])] {
            let lane = serde_json::json!({"items":items});
            assert_eq!(later_lane_date(lane.as_object().unwrap(), 0), None);
        }
    }

    #[test]
    fn flow_wait_terminal_render_shows_outcome_and_plain_note() {
        for (resolution, label) in [
            ("met", "met"),
            ("failed", "failed"),
            ("ended_without_resolving", "ended without resolving"),
        ] {
            let item = serde_json::json!({"text":"Ship", "state":"blocked", "wait":{
                "on":"CI", "ref":"flow:ci", "since_ms":0, "ref_state":"terminal",
                "ref_terminal_at_ms":100, "resolution":resolution, "resolution_note":"CI is green"
            }});
            let text = render_lane_item(item.as_object().unwrap(), 200, false);
            assert!(text.contains("(DONE "), "{text}");
            assert!(
                text.ends_with(&format!(" · {label}: CI is green")),
                "{text}"
            );
        }
    }

    #[test]
    fn external_wait_render_preserves_reference_without_terminal_decoration() {
        let reference = "external:CI run 1000000001 on example/repo";
        let item = serde_json::json!({"text":"Watch the CI run", "state":"blocked", "wait":{
            "on":"CI", "ref":reference, "since_ms":0, "ref_state":"pending"
        }});
        let text = render_lane_item(item.as_object().unwrap(), 200, false);
        assert!(text.contains(&format!("wait: CI {reference}")), "{text}");
        assert!(!text.contains("(DONE"), "{text}");
        assert!(!text.contains("(unresolved)"), "{text}");
    }

    #[test]
    fn board_open_ask_wait_root_renders_without_an_eta_label() {
        let item = serde_json::json!({"text":"Ship", "state":"blocked", "wait":{
            "on":"Peer", "ref":"item:ag_peer/dependency", "since_ms":200, "ref_state":"pending",
            "target_item":{"state":"blocked"},
            "root":{"kind":"ask", "ref":"ask:ask_release", "since_ms":100,
                "ask":{"id":"ask_release", "question":"Which release window?", "asked_at_ms":100}}
        }});
        for brief in [false, true] {
            let text = render_lane_item(item.as_object().unwrap(), 10 * 86_400_000, brief);
            let reference = if brief {
                "wait: Peer dependency (blocked)"
            } else {
                "wait: Peer item:ag_peer/dependency (blocked)"
            };
            let first = text.find(reference).unwrap_or_else(|| panic!("{text}"));
            let leaf = text.find("ask:ask_release").unwrap();
            assert!(
                first < leaf && text.contains("Which release window?"),
                "{text}"
            );
            assert!(
                !text.contains("overdue") && !text.to_lowercase().contains("eta"),
                "{text}"
            );
        }
    }

    #[test]
    fn board_summary_uses_the_owned_work_counts_when_available() {
        let rendered = render(&serde_json::json!({
            "args": {"verb": "show"},
            "now_ms": 1,
            "reply": {"state": {
                "blocks": [{"lane": "work", "props": {"status": "in_progress"}}],
                "workSummary": {"running": 2, "awaitingSettle": 1}
            }}
        }))
        .unwrap();
        assert!(rendered["rendered_text"]
            .as_str()
            .unwrap()
            .ends_with("ASKS: 0 open   WORK: 2 running, 1 awaiting settle"));
    }

    fn two_lane_digest_state() -> serde_json::Value {
        serde_json::json!({"laneBlocks":[
            {"id":"ln_alpha","title":"Catalog","status":"running","updated_at_ms":1,
                "items":[{"text":"alpha work","state":"active"}]},
            {"id":"ln_beta","title":"Inbox","status":"waiting","updated_at_ms":1,
                "items":[{"text":"beta work","state":"active"}]}
        ], "blocks":[]})
    }

    fn render_with_args(state: &serde_json::Value, args: serde_json::Value) -> String {
        render(&serde_json::json!({"args": args, "reply": {"state": state}, "now_ms": 1})).unwrap()
            ["rendered_text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn digest_counts_ask_waits_separately_from_overdue_work() {
        let now = 10 * 86_400_000_i64;
        let state = serde_json::json!({"laneBlocks":[{
            "id":"ln_alpha", "title":"Alpha", "status":"waiting", "updated_at_ms":1, "items":[
                {"text":"ask", "state":"blocked", "eta_ms":now - 86_400_000,
                 "wait":{"on":"person", "ref":"ask:question", "since_ms":now - 3 * 86_400_000}},
                {"text":"ordinary", "state":"active", "eta_ms":now - 1}
            ]
        }], "blocks":[]});
        for args in [
            serde_json::json!({"verb":"show", "digest":true}),
            serde_json::json!({"verb":"show", "digest":true, "lane":"ln_alpha"}),
        ] {
            let rendered = render(&serde_json::json!({
                "args":args, "reply":{"state":state}, "now_ms":now
            }))
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_string();
            assert!(rendered.contains("· 1 overdue"), "{rendered}");
            assert!(
                rendered.contains("· 1 waiting on the person (oldest 3d)"),
                "{rendered}"
            );
            assert!(!rendered.contains("2 overdue"), "{rendered}");
        }
    }

    #[test]
    fn digest_uses_oldest_ask_wait_and_keeps_other_waits_overdue() {
        let now = 10 * 86_400_000_i64;
        let state = serde_json::json!({"laneBlocks":[{
            "id":"ln_alpha", "title":"Alpha", "status":"waiting", "updated_at_ms":1, "items":[
                {"state":"blocked", "eta_ms":now + 1,
                 "wait":{"on":"person", "ref":"ask:new", "since_ms":now - 3_600_000}},
                {"state":"blocked", "eta_ms":now - 1,
                 "wait":{"on":"person", "ref":"ask:old", "since_ms":now - 4 * 86_400_000}},
                {"state":"blocked", "eta_ms":now - 1,
                 "wait":{"on":"CI", "ref":"flow:ci", "since_ms":now - 1}},
                {"state":"done", "eta_ms":now - 1,
                 "wait":{"on":"person", "ref":"ask:done", "since_ms":0}},
                {"state":"active", "eta_ms":now - 1,
                 "wait":{"on":"person", "ref":"ask:stale", "since_ms":0}}
            ]
        }], "blocks":[]});
        let rendered = render(&serde_json::json!({
            "args":{"verb":"show", "digest":true}, "reply":{"state":state}, "now_ms":now
        }))
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(rendered.contains("· 2 overdue"), "{rendered}");
        assert!(
            rendered.contains("· 2 waiting on the person (oldest 4d)"),
            "{rendered}"
        );
    }

    #[test]
    fn digest_with_lane_renders_only_that_lane() {
        let state = two_lane_digest_state();
        for selector in ["ln_beta", "Inbox"] {
            let rendered = render_with_args(
                &state,
                serde_json::json!({"verb": "show", "digest": true, "lane": selector}),
            );
            assert!(
                rendered.contains("ln_beta Inbox"),
                "selected lane missing: {rendered}"
            );
            assert!(
                !rendered.contains("ln_alpha") && !rendered.contains("Catalog"),
                "other lane leaked into lane-scoped digest: {rendered}"
            );
            assert_eq!(
                rendered.lines().count(),
                1,
                "lane-scoped digest must be one line: {rendered}"
            );
        }
    }

    #[test]
    fn digest_with_unknown_lane_is_refused_like_the_lane_view() {
        let state = two_lane_digest_state();
        let lane_view = render_with_args(
            &state,
            serde_json::json!({"verb": "show", "lane": "missing"}),
        );
        let digest = render_with_args(
            &state,
            serde_json::json!({"verb": "show", "digest": true, "lane": "missing"}),
        );
        assert_eq!(
            lane_view,
            "Error: no live lane matches \"missing\". The board has these lanes: \"Catalog\", \"Inbox\".",
        );
        assert_eq!(digest, lane_view, "digest refusal diverged: {digest}");
    }

    #[test]
    fn a_list_of_lanes_renders_each_named_lane_once_in_board_order() {
        let mut state = two_lane_digest_state();
        state["laneBlocks"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!(
                {"id":"ln_gamma","title":"Release","status":"running","updated_at_ms":1,
                    "items":[{"text":"gamma work","state":"active"}]}
            ));
        let show = |args: serde_json::Value| render_with_args(&state, args);
        let one = |lane: &str| show(serde_json::json!({"verb": "show", "lane": lane}));
        assert_eq!(
            show(serde_json::json!({"verb": "show", "lane": ["ln_gamma", "Catalog", "ln_alpha"]})),
            format!("{}\n{}", one("ln_alpha"), one("ln_gamma"))
        );
        assert_eq!(
            show(serde_json::json!({"verb": "show", "lane": ["Inbox"]})),
            one("ln_beta")
        );
        let digest = show(
            serde_json::json!({"verb": "show", "digest": true, "lane": ["Release", "Catalog"]}),
        );
        assert_eq!(digest.lines().count(), 2, "{digest}");
        assert!(digest.starts_with("ln_alpha Catalog"), "{digest}");
        assert!(digest.contains("\nln_gamma Release"), "{digest}");
    }

    #[test]
    fn a_list_names_every_unknown_lane_in_one_refusal_with_the_existing_titles() {
        let state = two_lane_digest_state();
        let refused = render_with_args(
            &state,
            serde_json::json!({"verb": "show", "lane": ["first", "Inbox", "second"]}),
        );
        assert!(
            refused.starts_with("Error: no live lane matches \"first\", \"second\"."),
            "{refused}"
        );
        assert!(refused.ends_with("\"Catalog\", \"Inbox\"."), "{refused}");
        assert!(!refused.contains("beta work"), "{refused}");
    }

    #[test]
    fn a_lane_list_must_hold_one_to_twenty_names() {
        let state = two_lane_digest_state();
        let show = |lane: serde_json::Value| {
            render(&serde_json::json!({"args": {"verb": "show", "lane": lane},
                    "reply": {"state": state}, "now_ms": 1}))
        };
        for lane in [
            serde_json::json!([]),
            serde_json::json!([" "]),
            serde_json::json!(["Inbox", 1]),
            serde_json::json!(vec!["Inbox"; 21]),
            serde_json::json!(1),
        ] {
            assert_eq!(show(lane).unwrap_err().code, "invalid_request");
        }
        assert!(show(serde_json::json!(vec!["Inbox"; 20])).is_ok());
    }

    fn blocked_lane_state(refs: &[&str]) -> serde_json::Value {
        serde_json::json!({"laneBlocks":[{
            "id":"ln_catalog","title":"Catalog","status":"waiting","updated_at_ms":1,
            "items": refs.iter().map(|reference| serde_json::json!({
                "text":"wait on work","state":"blocked",
                "wait":{"on":"worker","ref":reference,"since_ms":0}
            })).collect::<Vec<_>>()
        }], "blocks":[]})
    }

    #[test]
    fn digest_folds_identical_blocked_waits_with_a_count() {
        let reference = "work:wi_ct_00000000-0000-4000-8000-00000000011f:0:s8";
        let state = blocked_lane_state(&[reference; 15]);
        let rendered =
            render_with_args(&state, serde_json::json!({"verb": "show", "digest": true}));
        assert!(
            rendered.contains(&format!("15 blocked: worker {reference} ×15")),
            "identical waits were not folded with a count: {rendered}"
        );
        assert_eq!(
            rendered.matches(reference).count(),
            1,
            "folded wait repeated instead of folding: {rendered}"
        );
    }

    #[test]
    fn digest_keeps_distinct_blocked_waits_distinct() {
        let state = blocked_lane_state(&["work:wi_aaa:s8", "work:wi_bbb:s8"]);
        let rendered =
            render_with_args(&state, serde_json::json!({"verb": "show", "digest": true}));
        assert!(
            rendered.contains("2 blocked: worker work:wi_aaa:s8, worker work:wi_bbb:s8"),
            "distinct waits must stay two entries: {rendered}"
        );
        assert!(
            !rendered.contains("×"),
            "distinct waits must not fold: {rendered}"
        );
    }
}
