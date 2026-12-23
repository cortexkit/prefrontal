use prefrontal_core::rooms::BoardLaneItemState;
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::board_records::{Block, Item, Wait};

#[derive(Deserialize)]
pub(crate) struct LanePayload {
    pub title: String,
    pub status: String,
    pub items: Vec<LegacyItem>,
    #[serde(default, deserialize_with = "legacy_option")]
    attach: Option<Vec<Value>>,
}

impl LanePayload {
    pub fn attachments(&self) -> Vec<String> {
        self.attach
            .iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    }
}

#[derive(Deserialize)]
pub(crate) struct LegacyItem {
    #[serde(default, deserialize_with = "legacy_option")]
    pub id: Option<String>,
    pub text: String,
    state: BoardLaneItemState,
    #[serde(default, deserialize_with = "legacy_option")]
    eta_ms: Option<i64>,
    #[serde(default, deserialize_with = "legacy_option")]
    follow_up: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    note_ref: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    changed_at_ms: Option<i64>,
    #[serde(default, deserialize_with = "present_wait")]
    wait: Option<LegacyWait>,
}

impl LegacyItem {
    pub fn legacy_key(&self) -> String {
        self.id
            .clone()
            .unwrap_or_else(|| format!("~{}", crate::rooms::lane_item_id(&self.text)))
    }

    pub fn into_record(self, id: String, block: &Block, position: usize) -> Item {
        Item {
            id,
            lane_id: block.block_id.clone(),
            position: position as i64,
            text: self.text,
            state: self.state,
            eta_ms: self.eta_ms,
            follow_up: self.follow_up,
            note_ref: self.note_ref,
            changed_at: self.changed_at_ms.unwrap_or(block.updated_at),
            content_changed_at: None,
            eta_pushback_count: 0,
            owning_flow: None,
            retired_at: block.retired_at,
            wait: self.wait.map(|wait| Wait {
                reference: wait.reference,
                on: wait.on,
                since: wait.since_ms.unwrap_or(block.updated_at),
                declined_by: wait.declined_by,
                declined_at: wait.declined_at_ms,
                declined_reason: wait.declined_reason,
                resolution: wait.resolution,
                resolution_note: wait.resolution_note,
                resolved_at: wait.resolved_at_ms,
            }),
        }
    }
}

#[derive(Deserialize)]
struct LegacyWait {
    on: String,
    #[serde(rename = "ref", default, deserialize_with = "legacy_option")]
    reference: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    since_ms: Option<i64>,
    #[serde(default, deserialize_with = "legacy_option")]
    declined_by: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    declined_at_ms: Option<i64>,
    #[serde(default, deserialize_with = "legacy_option")]
    declined_reason: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    resolution: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    resolution_note: Option<String>,
    #[serde(default, deserialize_with = "legacy_option")]
    resolved_at_ms: Option<i64>,
}

// A missing wait is fine; a present value must carry a string `on` label.
fn present_wait<'de, D: Deserializer<'de>>(d: D) -> Result<Option<LegacyWait>, D::Error> {
    LegacyWait::deserialize(d).map(Some)
}

// For optional fields legacy reads ignored values of the wrong JSON type.
pub(crate) fn legacy_option<'de, D: Deserializer<'de>, T: for<'a> Deserialize<'a>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Ok(T::deserialize(Value::deserialize(d)?).ok())
}
