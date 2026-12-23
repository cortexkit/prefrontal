use rusqlite::{params, Connection};
use serde_json::Value;

use super::{json_err, response_photos::photo_pointers_conn};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskThreadEntry {
    pub who: String,
    pub text: String,
    pub at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub deliver: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub delivered_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub attachment_indexes: Option<Vec<usize>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub artifact_ids: Option<Vec<String>>,
}

pub(super) fn wire_entries(
    conn: &Connection,
    entries: &[AskThreadEntry],
) -> rusqlite::Result<Value> {
    entries
        .iter()
        .map(|entry| {
            let mut wire = serde_json::to_value(entry).map_err(json_err)?;
            if let Some(ids) = &entry.artifact_ids {
                wire["attachments"] = photo_pointers_conn(conn, ids)?;
            }
            Ok(wire)
        })
        .collect::<rusqlite::Result<Vec<_>>>()
        .map(Value::Array)
}

pub(crate) fn mark_delivered_conn(
    conn: &Connection,
    id: &str,
    index: u64,
    landed_at_ms: i64,
) -> rusqlite::Result<()> {
    let path = format!("$[{index}]");
    // Keep the first confirmed landing. The receipt and entry clocks can differ,
    // so the displayed delivery time must not precede the entry's timestamp.
    conn.execute(
        "UPDATE ask_requests SET thread_json=json_set(thread_json,?2||'.deliveredMs',
            max(?3,json_extract(thread_json,?2||'.atMs')))
         WHERE request_id=?1 AND json_extract(thread_json,?2||'.who')='user'
           AND json_type(thread_json,?2||'.atMs')='integer'
           AND json_extract(thread_json,?2||'.deliveredMs') IS NULL",
        params![id, path, landed_at_ms],
    )?;
    Ok(())
}
