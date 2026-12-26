use rusqlite::Connection;
use serde_json::{Map, Value};

use super::{
    board_update_item_fingerprint, cap_chars, eta_from_wait, room_error, sql_bail, sql_room_error,
    validate_item_metadata, BoardLaneItemState, BoardUpdateOperation, ItemTextPatch, LaneItemInput,
    LaneSelector, LaneWaitInput, PeerWaitDeclineInput, RoomStoreError, RoomStoreErrorCode,
    BOARD_ITEM_OP_EXAMPLE, BOARD_LANE_ITEM_CAP, BOARD_LANE_ITEM_TEXT_CAP, BOARD_LANE_OP_EXAMPLE,
    BOARD_LANE_STATUS_CAP, BOARD_LANE_TITLE_CAP, BOARD_POST_OP_EXAMPLE,
    BOARD_RETIRE_LANE_OP_EXAMPLE,
};

const BOARD_ADD_ITEM_OP_EXAMPLE: &str = r#"{"op":"add_item","lane":"Open threads","item":{"text":"Review the patch","state":"pending"}}"#;

// Discard core-authored fields before strict decoding so a read reply can be
// echoed without overriding timestamps, counters, or decorations.
const BOARD_LANE_OUTPUT_FIELDS: &[&str] = &["updated_at_ms", "attached"];
const BOARD_ITEM_OUTPUT_FIELDS: &[&str] = &[
    "changed_at_ms",
    "content_changed_at_ms",
    "eta_source",
    "eta_pushback_count",
];
const BOARD_LANE_FIELDS: &[&str] = &["id", "title", "status", "items", "attach", "drop"];
const BOARD_LANE_ITEM_FIELDS: &[&str] = &[
    "id",
    "text",
    "state",
    "reopen",
    "wait",
    "eta_ms",
    "eta",
    "follow_up",
    "note_ref",
];
const BOARD_WAIT_OUTPUT_FIELDS: &[&str] = &[
    "on",
    "since_ms",
    "resolution",
    "resolution_note",
    "resolved_at_ms",
    "ref_state",
    "ref_terminal_at_ms",
    "rotten",
    "agent_id",
    "display_name",
    "sender",
    "excerpt",
    "declined_by",
    "declined_at_ms",
    "declined_reason",
];

fn strip_board_output_fields(value: &mut Value, fields: &[&str]) {
    if let Some(object) = value.as_object_mut() {
        for field in fields {
            object.remove(*field);
        }
    }
}

pub(super) fn strip_board_item_output_fields(item: &mut Value) {
    strip_board_output_fields(item, &["id"]);
    strip_board_item_decorations(item);
}

fn strip_board_item_decorations(item: &mut Value) {
    if item["eta_source"] == "wait" {
        // The wait's displayed ETA must not replace a manual ETA that serves
        // as a fallback when the wait has no due time of its own.
        strip_board_output_fields(item, &["eta_ms"]);
    }
    strip_board_output_fields(item, BOARD_ITEM_OUTPUT_FIELDS);
    if let Some(wait) = item.get_mut("wait") {
        strip_board_output_fields(wait, BOARD_WAIT_OUTPUT_FIELDS);
        name_wait_ref_kind(wait);
    }
    move_wait_eta_to_item(item);
}

/// Every other tool names an ask, a work item or an artifact by its id alone,
/// and the id's own prefix already says which of them it is.
fn name_wait_ref_kind(wait: &mut Value) {
    let Some(reference) = wait["ref"].as_str() else {
        return;
    };
    let kind = match reference.split_once('_') {
        Some(("ask", _)) => "ask",
        Some(("wi" | "bg", _)) => "work",
        Some(("art", _)) => "artifact",
        _ => return,
    };
    wait["ref"] = Value::from(format!("{kind}:{reference}"));
}

/// An ETA belongs to the item, but agents often write it inside `wait`, where
/// it can only mean the same thing. It stays there, and is refused, when the
/// item names a different ETA of its own.
fn move_wait_eta_to_item(item: &mut Value) {
    for field in ["eta", "eta_ms"] {
        let Some(eta) = item["wait"].get(field).cloned() else {
            continue;
        };
        let other = if field == "eta" { "eta_ms" } else { "eta" };
        let own = &item[field];
        if item.get(other).is_some() || !(own.is_null() || *own == eta) {
            continue;
        }
        item[field] = eta;
        strip_board_output_fields(&mut item["wait"], &[field]);
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LaneItemPatchInput {
    /// Lane id or exact title. An item named by its id needs none.
    #[serde(default)]
    pub(super) lane: Option<String>,
    /// Item id or exact text.
    pub(super) item: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) text: Option<String>,
    #[serde(default)]
    pub(super) state: Option<BoardLaneItemState>,
    #[serde(default)]
    pub(super) reopen: bool,
    #[serde(default)]
    pub(super) wait: Option<LaneWaitInput>,
    #[serde(default)]
    pub(super) eta_ms: Option<i64>,
    #[serde(default)]
    pub(super) eta: ItemTextPatch,
    #[serde(default)]
    pub(super) follow_up: ItemTextPatch,
    #[serde(default)]
    pub(super) note_ref: Option<String>,
}

impl LaneItemPatchInput {
    pub(super) fn validate_changes(&self) -> rusqlite::Result<()> {
        if self.state.is_none()
            && self.text.is_none()
            && self.eta.0.is_none()
            && self.eta_ms.is_none()
            && self.follow_up.0.is_none()
        {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                "item op changes nothing: give text, state, wait, eta or follow_up",
            );
        }
        if let Some(text) = &self.text {
            validate_lane_item_text(text)?;
        }
        Ok(())
    }
}

/// One new item for an existing live lane, named by its id or exact title.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LaneItemAddInput {
    pub(super) lane: String,
    pub(super) item: LaneItemInput,
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields, bound(deserialize = "I: serde::Deserialize<'de>"))]
pub(super) struct LaneReplaceInput<I = LaneItemInput> {
    pub(super) id: Option<String>,
    pub(super) title: String,
    pub(super) status: String,
    // Only omission preserves items; a supplied null remains an invalid replacement.
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) items: Option<Vec<I>>,
    #[serde(default)]
    pub(super) attach: Vec<String>,
    /// Ids of open items this op may leave out of `items`; see the board tool's lane op.
    #[serde(default)]
    pub(super) drop: Vec<String>,
}

pub(super) fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ToolLaneItemInput {
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) text: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) state: Option<BoardLaneItemState>,
    #[serde(default)]
    pub(super) reopen: bool,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) wait: Option<Option<LaneWaitInput>>,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) eta_ms: Option<Option<i64>>,
    #[serde(default)]
    pub(super) eta: ItemTextPatch,
    #[serde(default)]
    pub(super) follow_up: ItemTextPatch,
    #[serde(default, deserialize_with = "deserialize_present")]
    pub(super) note_ref: Option<Option<String>>,
}

pub(super) fn validate_lane_input(
    conn: &Connection,
    input: &LaneReplaceInput,
) -> rusqlite::Result<()> {
    validate_lane_header(input)?;
    if input
        .items
        .as_ref()
        .is_some_and(|items| items.len() > BOARD_LANE_ITEM_CAP)
    {
        return lane_item_cap_refusal();
    }
    for item in input.items.iter().flatten() {
        validate_lane_item(conn, item)?;
    }
    Ok(())
}

pub(super) fn validate_lane_header<I>(input: &LaneReplaceInput<I>) -> rusqlite::Result<()> {
    cap_chars(&input.title, BOARD_LANE_TITLE_CAP, "lane.title")?;
    cap_chars(&input.status, BOARD_LANE_STATUS_CAP, "lane.status")
}

pub(super) fn lane_item_cap_refusal<T>() -> rusqlite::Result<T> {
    sql_bail(
        RoomStoreErrorCode::Validation,
        format!("lane.items exceeds the {BOARD_LANE_ITEM_CAP}-item cap"),
    )
}

/// The checks one item gets inside a lane op, shared by the add_item op so a
/// single added item is held to exactly the same rules.
pub(super) fn validate_lane_item(conn: &Connection, item: &LaneItemInput) -> rusqlite::Result<()> {
    validate_lane_item_text(&item.text)?;
    let derived = eta_from_wait(
        conn,
        item.state,
        item.wait.as_ref().and_then(|wait| wait.r#ref.as_deref()),
    )?;
    validate_item_metadata(
        item.eta_ms.filter(|_| !derived),
        item.eta.as_deref().filter(|_| !derived),
        item.follow_up.as_deref(),
        item.note_ref.as_deref(),
    )?;
    if let Some(wait) = &item.wait {
        if item.state != BoardLaneItemState::Blocked {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                format!(
                    "lane item {:?} carries wait but state is not blocked",
                    item.text
                ),
            );
        }
        if wait.on.trim().is_empty() {
            return sql_bail(
                RoomStoreErrorCode::Validation,
                "lane.items[].wait.on is empty",
            );
        }
        if let Some(reference) = wait.r#ref.as_deref() {
            let valid = if reference.starts_with("external:") {
                true
            } else {
                reference.split_once(':').is_some_and(|(kind, id)| {
                    matches!(
                        kind,
                        "ask" | "artifact" | "work" | "consult" | "peer" | "pm" | "item" | "flow"
                    ) && !id.is_empty()
                })
            };
            if !valid {
                return sql_bail(
                    RoomStoreErrorCode::Validation,
                    format!(
                        "lane item {:?} has invalid wait.ref {reference:?}; use an existing ask:, work:, consult:, artifact:, peer:, flow:, item:<agent_id>/<item_id>, or external:<text> ref",
                        item.text
                    ),
                );
            }
        }
    }
    Ok(())
}

pub(super) fn validate_lane_item_text(text: &str) -> rusqlite::Result<()> {
    cap_chars(text, BOARD_LANE_ITEM_TEXT_CAP, "lane.items[].text")
}

/// Refuse a whole board update before it reaches the store writer when its size
/// alone shows it can't be a normal update, so one call can't hold the writer
/// for long. The per-lane item cap (25) is checked per op later, where an over-cap
/// lane is refused on its own and the other ops still apply; this bound sits far
/// above it so only oversized calls fail as a whole.
/// The operation of a batch entry: the one it names, or, if it names none, the only one
/// that its fields can mean. An operation that takes something away is never guessed.
pub fn board_op_name(op: &Value) -> Option<&str> {
    op["op"]
        .as_str()
        .filter(|name| !name.trim().is_empty())
        .or_else(|| {
            if op["lane"].is_object() {
                Some("lane")
            } else if op["item"].is_object() {
                Some("add_item")
            } else if op["item"].is_string() {
                Some("item")
            } else if op["blockId"].is_string() && op["props"].is_object() {
                Some("post")
            } else {
                None
            }
        })
}

const BOARD_OPS: &str = r#"use "lane" to create or replace a lane, "add_item" to add an item, "item" to change one, "post" for your status, "retire_lane" to close a lane, "retire" to remove a status block, or "decline" to refuse a wait on you"#;

pub fn check_board_update_counts(ops: &[Value]) -> Result<(), RoomStoreError> {
    const MAX_OPS: usize = 64;
    const MAX_LANE_ITEMS: usize = 200;
    if ops.len() > MAX_OPS {
        return Err(room_error(
            RoomStoreErrorCode::BoardUpdateSplitRequired,
            "board.update takes at most 64 ops in one call. Split the ops into several calls.",
        ));
    }
    if ops.iter().any(|op| {
        board_op_name(op) == Some("lane")
            && op
                .pointer("/lane/items")
                .or_else(|| op.get("items"))
                .and_then(Value::as_array)
                .is_some_and(|items| items.len() > MAX_LANE_ITEMS)
    }) {
        return Err(room_error(
            RoomStoreErrorCode::BoardUpdateSplitRequired,
            "A lane op has more than 200 items, far over the 25-item cap, so the whole update was refused. Split the lane, or update items one at a time with item ops.",
        ));
    }
    Ok(())
}

/// A lane op's lane, ready to decode. Fields that agents write beside `lane` instead of
/// inside it are moved there, because they can mean nothing else. The refusal names every
/// wrong or missing field at once, so that one more call is enough. `keeps_by_id` says
/// whether an item sent with its id may leave out what stays as it is.
fn lane_value(
    index: usize,
    object: &Map<String, Value>,
    keeps_by_id: bool,
) -> rusqlite::Result<Value> {
    let mut lane = object.get("lane").cloned().unwrap_or_default();
    if !lane.is_object() {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("op {index} (lane) needs lane as an object; expected shape: {BOARD_LANE_OP_EXAMPLE}"),
        );
    }
    let mut problems = Vec::new();
    for (field, value) in object {
        if matches!(field.as_str(), "op" | "lane") {
            continue;
        }
        match lane.as_object_mut() {
            Some(lane) if BOARD_LANE_FIELDS.contains(&field.as_str()) => {
                lane.entry(field.as_str()).or_insert_with(|| value.clone());
            }
            _ => problems.push(format!("the op has unknown field {field:?}")),
        }
    }
    if let Some(items) = lane.get_mut("items").and_then(Value::as_array_mut) {
        for item in items {
            strip_board_item_decorations(item);
        }
    }
    strip_board_output_fields(&mut lane, BOARD_LANE_OUTPUT_FIELDS);
    fields_problems(
        "lane",
        &lane,
        BOARD_LANE_FIELDS,
        &["title", "status"],
        &mut problems,
    );
    for (position, item) in lane["items"].as_array().into_iter().flatten().enumerate() {
        let needed: &[&str] = if keeps_by_id && item["id"].is_string() {
            &[]
        } else {
            &["text", "state"]
        };
        let name = format!("items[{position}]");
        fields_problems(&name, item, BOARD_LANE_ITEM_FIELDS, needed, &mut problems);
    }
    if !problems.is_empty() {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!(
                "op {index} (lane) can't be read: {}; an item's state is pending, active, blocked or done; expected shape: {BOARD_LANE_OP_EXAMPLE}",
                problems.join("; ")
            ),
        );
    }
    Ok(lane)
}

/// Note the fields that `value` has but shouldn't, and those that it lacks.
fn fields_problems(
    name: &str,
    value: &Value,
    known: &[&str],
    needed: &[&str],
    problems: &mut Vec<String>,
) {
    let Some(object) = value.as_object() else {
        problems.push(format!("{name} must be an object"));
        return;
    };
    let unknown: Vec<&str> = object
        .keys()
        .map(String::as_str)
        .filter(|field| !known.contains(field))
        .collect();
    let missing: Vec<&str> = needed
        .iter()
        .copied()
        .filter(|field| !object.contains_key(*field))
        .collect();
    for (what, fields) in [("has unknown", unknown), ("is missing", missing)] {
        if !fields.is_empty() {
            problems.push(format!("{name} {what} field(s) {}", fields.join(", ")));
        }
    }
}

fn decode_lane_value<I: serde::de::DeserializeOwned>(
    index: usize,
    lane: Value,
) -> rusqlite::Result<LaneReplaceInput<I>> {
    serde_json::from_value(lane).map_err(|error| {
        sql_room_error(room_error(
            RoomStoreErrorCode::InvalidRequest,
            format!(
                "op {index} (lane) has an invalid field: {error}; expected shape: {BOARD_LANE_OP_EXAMPLE}"
            ),
        ))
    })
}

pub(super) fn decode_tool_lane(
    index: usize,
    raw: &Value,
) -> rusqlite::Result<LaneReplaceInput<ToolLaneItemInput>> {
    decode_lane_value(
        index,
        lane_value(
            index,
            raw.as_object().expect("a named op is an object"),
            true,
        )?,
    )
}

pub(super) fn decode_board_update_operation(
    index: usize,
    raw: &serde_json::Value,
) -> rusqlite::Result<BoardUpdateOperation> {
    let object = raw.as_object().ok_or_else(|| {
        sql_room_error(room_error(
            RoomStoreErrorCode::InvalidRequest,
            format!("op {index} must be an object"),
        ))
    })?;
    let Some(operation) = board_op_name(raw) else {
        let is_post = ["post", "props", "blockId"]
            .iter()
            .any(|field| object.contains_key(*field));
        let example = if is_post {
            BOARD_POST_OP_EXAMPLE
        } else {
            BOARD_LANE_OP_EXAMPLE
        };
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("op {index} is missing field op: {BOARD_OPS}; expected shape: {example}"),
        );
    };
    let mut input_value = raw.clone();
    input_value
        .as_object_mut()
        .expect("raw object checked above")
        .remove("op");

    match operation {
        "decline" => {
            let decline: PeerWaitDeclineInput =
                serde_json::from_value(input_value).map_err(|error| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::InvalidRequest,
                        format!("op {index} (decline) requires ref and reason: {error}"),
                    ))
                })?;
            cap_chars(&decline.reason, 200, "decline.reason")?;
            if decline.reason.trim().is_empty() || decline.reason.chars().any(char::is_control) {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    "decline.reason must be nonempty plain text",
                );
            }
            Ok(BoardUpdateOperation::Decline(decline))
        }
        "lane" => {
            let mut lane_value = lane_value(index, object, false)?;
            let echoed_ids = lane_value["items"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|item| item["id"].as_str().map(str::to_owned))
                .collect::<Vec<_>>();
            if let Some(items) = lane_value.get_mut("items").and_then(Value::as_array_mut) {
                for item in items {
                    strip_board_output_fields(item, &["id"]);
                }
            }
            let mut lane: LaneReplaceInput = decode_lane_value(index, lane_value)?;
            for (item, id) in lane.items.iter_mut().flatten().zip(echoed_ids) {
                item.echoed_id = id;
            }
            Ok(BoardUpdateOperation::Lane(lane))
        }
        "add_item" => {
            if let Some(field) = object
                .keys()
                .find(|key| !matches!(key.as_str(), "op" | "lane" | "item"))
            {
                return sql_bail(RoomStoreErrorCode::InvalidRequest, format!("op {index} (add_item) has unknown field {field:?}; expected shape: {BOARD_ADD_ITEM_OP_EXAMPLE}"));
            }
            let missing: Vec<&str> = ["lane", "item"]
                .into_iter()
                .filter(|field| !object.contains_key(*field))
                .collect();
            if !missing.is_empty() {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (add_item) is missing field(s) {}; expected shape: {BOARD_ADD_ITEM_OP_EXAMPLE}",
                        missing.join(", ")
                    ),
                );
            }
            // An echoed read result may carry output fields; drop them as a lane op does.
            if let Some(item) = input_value.get_mut("item") {
                strip_board_item_output_fields(item);
            }
            let add: LaneItemAddInput = serde_json::from_value(input_value).map_err(|error| {
                sql_room_error(room_error(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (add_item) has an invalid field: {error}; expected shape: {BOARD_ADD_ITEM_OP_EXAMPLE}"
                    ),
                ))
            })?;
            Ok(BoardUpdateOperation::AddItem(add))
        }
        "retire_lane" => {
            let selector = if let Some(id_value) = object.get("id") {
                if object.contains_key("title") {
                    return sql_bail(
                        RoomStoreErrorCode::InvalidRequest,
                        format!(
                            "op {index} (retire_lane) accepts exactly one of id or title; expected shape: {BOARD_RETIRE_LANE_OP_EXAMPLE}"
                        ),
                    );
                }
                let id = id_value.as_str().ok_or_else(|| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::InvalidRequest,
                        format!(
                            "op {index} (retire_lane) id must be a string; expected shape: {BOARD_RETIRE_LANE_OP_EXAMPLE}"
                        ),
                    ))
                })?;
                LaneSelector::Id(id.to_string())
            } else if let Some(title_value) = object.get("title") {
                let title = title_value.as_str().ok_or_else(|| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::InvalidRequest,
                        format!(
                            "op {index} (retire_lane) title must be a string; expected shape: {BOARD_RETIRE_LANE_OP_EXAMPLE}"
                        ),
                    ))
                })?;
                LaneSelector::Title(title.to_string())
            } else {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (retire_lane) requires id or title; expected shape: {BOARD_RETIRE_LANE_OP_EXAMPLE}"
                    ),
                );
            };
            Ok(BoardUpdateOperation::RetireLane(selector))
        }
        "item" => {
            if !object.contains_key("item") {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (item) is missing field(s) item; expected shape: {BOARD_ITEM_OP_EXAMPLE}"
                    ),
                );
            }
            input_value
                .as_object_mut()
                .expect("object checked above")
                .remove("sendId");
            strip_board_item_output_fields(&mut input_value);
            let mut patch: LaneItemPatchInput = serde_json::from_value(input_value).map_err(|error| {
                sql_room_error(room_error(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (item) has an invalid field: {error}; expected shape: {BOARD_ITEM_OP_EXAMPLE}"
                    ),
                ))
            })?;
            if patch.state.is_none() && patch.wait.is_some() {
                patch.state = Some(BoardLaneItemState::Blocked);
            }
            if patch.state == Some(BoardLaneItemState::Blocked)
                && object.get("wait").is_some_and(Value::is_null)
            {
                return sql_bail(
                    RoomStoreErrorCode::Validation,
                    "a blocked item needs its wait; leave wait out to keep it, or send another state",
                );
            }
            let send_id = match object.get("sendId") {
                None => None,
                Some(Value::String(send_id)) => Some(send_id.clone()),
                Some(_) => {
                    return sql_bail(
                        RoomStoreErrorCode::InvalidRequest,
                        format!("op {index} (item) sendId must be a string"),
                    );
                }
            };
            let fingerprint = board_update_item_fingerprint(raw);
            Ok(BoardUpdateOperation::Item {
                patch,
                send_id,
                fingerprint,
            })
        }
        "post" => {
            if object.get("lane").and_then(Value::as_str) == Some("lanes") {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} must use the lane operation; expected shape: {BOARD_LANE_OP_EXAMPLE}"
                    ),
                );
            }
            if object.get("lane").and_then(Value::as_str) == Some("chat") {
                return sql_bail(
                    RoomStoreErrorCode::ChatLaneRetired,
                    "the board chat lane is retired; use the typed transcript for conversation",
                );
            }
            let missing: Vec<&str> = ["lane", "blockId", "kind", "props", "sendId"]
                .into_iter()
                .filter(|field| !object.contains_key(*field))
                .collect();
            if !missing.is_empty() {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (post) is missing field(s) {}; expected shape: {BOARD_POST_OP_EXAMPLE}",
                        missing.join(", ")
                    ),
                );
            }
            let post = serde_json::from_value(input_value).map_err(|error| {
                sql_room_error(room_error(
                    RoomStoreErrorCode::InvalidRequest,
                    format!("op {index} (post) has an invalid field: {error}"),
                ))
            })?;
            Ok(BoardUpdateOperation::Post(post))
        }
        "retire" => {
            let missing: Vec<&str> = ["blockId", "sendId"]
                .into_iter()
                .filter(|field| !object.contains_key(*field))
                .collect();
            if !missing.is_empty() {
                return sql_bail(
                    RoomStoreErrorCode::InvalidRequest,
                    format!(
                        "op {index} (retire) is missing field(s) {}; expected shape: {{\"op\":\"retire\",\"blockId\":\"artifact.report\"}}",
                        missing.join(", ")
                    ),
                );
            }
            let retire = serde_json::from_value(input_value).map_err(|error| {
                sql_room_error(room_error(
                    RoomStoreErrorCode::InvalidRequest,
                    format!("op {index} (retire) has an invalid field: {error}"),
                ))
            })?;
            Ok(BoardUpdateOperation::Retire(retire))
        }
        "ask" => sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("op {index} (ask) is not supported; use the ask tool"),
        ),
        other => sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("op {index} has unknown operation {other}; {BOARD_OPS}"),
        ),
    }
}

#[cfg(test)]
mod count_tests {
    use super::check_board_update_counts;
    use serde_json::{json, Value};

    fn lane(items: usize) -> Value {
        json!({"op": "lane", "lane": {"title": "t", "status": "s",
            "items": (0..items).map(|i| json!({"text": format!("item {i}"), "state": "pending"})).collect::<Vec<_>>()}})
    }

    #[test]
    fn only_oversized_updates_fail_as_a_whole() {
        // A lane just over the 25-item cap passes here and is refused per op later.
        assert!(check_board_update_counts(&[lane(26)]).is_ok());
        assert!(check_board_update_counts(&[lane(200)]).is_ok());
        assert!(check_board_update_counts(&[lane(201)]).is_err());
        let ops = vec![json!({"op": "item"}); 64];
        assert!(check_board_update_counts(&ops).is_ok());
        let ops = vec![json!({"op": "item"}); 65];
        assert!(check_board_update_counts(&ops).is_err());
    }
}

#[cfg(test)]
mod wait_eta_tests {
    use super::{board_op_name, decode_board_update_operation, decode_tool_lane};
    use crate::rooms::BoardUpdateOperation;
    use serde_json::{json, Value};

    const ETA: &str = "2026-12-23T01:30Z";

    fn item_op(fields: Value) -> Value {
        let mut op = json!({"op":"item","lane":"Release","item":"Tests pass","sendId":"s","state":"blocked"});
        for (key, value) in fields.as_object().unwrap() {
            op[key] = value.clone();
        }
        op
    }

    #[test]
    fn an_eta_inside_wait_is_the_items_eta() {
        for (fields, eta, eta_ms) in [
            (
                json!({"wait":{"ref":"external:CI","eta":ETA}}),
                Some(ETA),
                None,
            ),
            (
                json!({"eta":ETA,"wait":{"ref":"external:CI","eta":ETA}}),
                Some(ETA),
                None,
            ),
            (
                json!({"wait":{"ref":"external:CI","eta_ms":5}}),
                None,
                Some(5),
            ),
        ] {
            let decoded = decode_board_update_operation(0, &item_op(fields.clone())).unwrap();
            let BoardUpdateOperation::Item { patch, .. } = decoded else {
                panic!("{fields}");
            };
            assert_eq!(patch.eta.0.flatten().as_deref(), eta, "{fields}");
            assert_eq!(patch.eta_ms, eta_ms, "{fields}");
        }
        let lane = json!({"op":"lane","lane":{"title":"Release","status":"Waiting","items":[
            {"text":"Tests pass","state":"blocked","wait":{"ref":"external:CI","eta":ETA}}]}});
        let lane = decode_tool_lane(0, &lane).unwrap();
        assert_eq!(
            lane.items.unwrap().remove(0).eta.0.flatten().as_deref(),
            Some(ETA)
        );
    }

    #[test]
    fn a_bare_id_names_what_the_item_waits_on() {
        for (given, stored) in [
            ("ask_cec59389ca6c2814", "ask:ask_cec59389ca6c2814"),
            ("wi_43c49510", "work:wi_43c49510"),
            ("bg_0e36118d", "work:bg_0e36118d"),
            ("art_1234abcd", "artifact:art_1234abcd"),
            ("ask:ask_cec59389ca6c2814", "ask:ask_cec59389ca6c2814"),
            ("external:ask_nobody", "external:ask_nobody"),
            ("it_66e95a48", "it_66e95a48"),
        ] {
            let fields = json!({"wait":{"ref":given}});
            let decoded = decode_board_update_operation(0, &item_op(fields)).unwrap();
            let BoardUpdateOperation::Item { patch, .. } = decoded else {
                panic!("{given}");
            };
            assert_eq!(
                patch.wait.unwrap().r#ref.as_deref(),
                Some(stored),
                "{given}"
            );
        }
        let lane = json!({"op":"lane","lane":{"title":"Release","status":"Waiting","items":[
            {"text":"Approved","state":"blocked","wait":{"ref":"ask_cec59389ca6c2814"}}]}});
        let lane = decode_tool_lane(0, &lane).unwrap();
        let wait = lane.items.unwrap().remove(0).wait.flatten().unwrap();
        assert_eq!(wait.r#ref.as_deref(), Some("ask:ask_cec59389ca6c2814"));
    }

    /// An agent that forgets `op` gets its call done when the fields allow only one
    /// reading, and never when the reading would take something away.
    #[test]
    fn an_op_without_its_name_runs_if_its_fields_mean_only_one() {
        for (op, name) in [
            (json!({"lane":{"title":"Docs"}}), Some("lane")),
            (json!({"op":" ","lane":{"title":"Docs"}}), Some("lane")),
            (
                json!({"lane":"Docs","item":{"text":"Audit"}}),
                Some("add_item"),
            ),
            (
                json!({"lane":"Docs","item":"Audit","state":"done"}),
                Some("item"),
            ),
            (
                json!({"lane":"status","blockId":"status.main","props":{}}),
                Some("post"),
            ),
            (json!({"op":"item","lane":{"title":"Docs"}}), Some("item")),
            (json!({"id":"ln_0123abcd"}), None),
            (json!({"title":"Docs"}), None),
            (json!({"blockId":"artifact.report"}), None),
            (json!({"ref":"item:agent_a/it_b","reason":"No"}), None),
        ] {
            assert_eq!(board_op_name(&op), name, "{op}");
        }
        assert!(matches!(
            decode_board_update_operation(0, &json!({"lane":"Docs","item":"Audit","state":"done"})),
            Ok(BoardUpdateOperation::Item { .. })
        ));
    }

    /// An agent that got one fault for each call needed seven calls for a lane.
    #[test]
    fn one_refusal_names_every_fault_of_a_lane() {
        let sent = json!({"lane":{"id":"docs","items":[
            {"item":"Audit the README","state":"blocked"},
            {"id":"it_0123abcd","note":"later"},
            {"text":"Publish"}
        ]}});
        let error = decode_tool_lane(0, &sent).err().unwrap().to_string();
        for part in [
            "lane is missing field(s) title, status",
            "items[0] has unknown field(s) item",
            "items[0] is missing field(s) text",
            "items[1] has unknown field(s) note",
            "items[2] is missing field(s) state",
            "pending, active, blocked or done",
            "expected shape",
        ] {
            assert!(error.contains(part), "{part}: {error}");
        }
        // An item that the board knows by its id keeps what the op leaves out.
        assert!(!error.contains("items[1] is missing"), "{error}");
    }

    #[test]
    fn lane_fields_beside_the_lane_count_as_the_lanes() {
        let sent = json!({"op":"lane","lane":{"title":"Docs","status":"Open"},
            "drop":["it_0123abcd"],"status":"ignored","items":[{"text":"Audit","state":"active"}]});
        let lane = decode_tool_lane(0, &sent).unwrap();
        assert_eq!(lane.drop, ["it_0123abcd"]);
        assert_eq!(lane.status, "Open", "the lane's own field wins");
        assert_eq!(lane.items.unwrap().len(), 1);
        let error = decode_tool_lane(0, &json!({"op":"lane","lane":{},"colour":"red"}));
        assert!(error
            .err()
            .unwrap()
            .to_string()
            .contains("unknown field \"colour\""));
    }

    #[test]
    fn two_different_etas_are_refused() {
        for own in [json!({"eta":"2026-12-23T02:30Z"}), json!({"eta_ms":5})] {
            let mut fields = own.clone();
            fields["wait"] = json!({"ref":"external:CI","eta":ETA});
            let error = match decode_board_update_operation(0, &item_op(fields)) {
                Ok(_) => panic!("{own} was accepted"),
                Err(error) => error.to_string(),
            };
            assert!(error.contains("unknown field `eta`"), "{error}");
        }
    }
}
