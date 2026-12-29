//! What a carried question has besides its row and is newer than the form of the rows.
//!
//! A reader refuses a row with a column, or a table, that it doesn't know, but passes over
//! header members. So these facts travel in the header: an older computer takes the
//! question without them instead of refusing the whole Fonso.

use std::collections::BTreeMap;

use rusqlite::{params, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

/// Columns that no carried row has, by table. A reader up to 0.1.11 has none of them.
const NOT_IN_ROWS: [(&str, &str); 2] = [
    ("ask_requests", "attachments_revised_at_ms"),
    ("ask_kept_for_later", "by"),
];

pub(super) fn is_left_out(table: &str, column: &str) -> bool {
    NOT_IN_ROWS.contains(&(table, column))
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct AskExtras {
    /// The Fonso put the question aside itself. Left out when the person did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub parked_by_asker: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments_revised_at_ms: Option<i64>,
    /// What had closed the question before it was opened again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<PreviousOutcome>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PreviousOutcome {
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    pub at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub reopened_by: String,
    pub reopened_at_ms: i64,
    pub revision: i64,
}

impl PreviousOutcome {
    /// Whether this version's table takes it. A later version may know more words.
    fn is_known(&self) -> bool {
        matches!(self.outcome.as_str(), "answered" | "dismissed" | "default")
            && matches!(self.reopened_by.as_str(), "person" | "asker")
    }
}

/// The extras of the carried questions by question id, without those that have none.
/// `keys` are the row keys of the questions, each a JSON list with the id.
pub(super) fn export<'a>(
    tx: &Transaction<'_>,
    keys: impl Iterator<Item = &'a str>,
) -> rusqlite::Result<BTreeMap<String, AskExtras>> {
    let mut own = tx.prepare_cached(
        "SELECT attachments_revised_at_ms,
                EXISTS(SELECT 1 FROM ask_kept_for_later k WHERE k.request_id=a.request_id AND k.by='asker')
         FROM ask_requests a WHERE a.request_id=?1",
    )?;
    let mut previous = tx.prepare_cached(
        "SELECT outcome,answer,at_ms,note,reopened_by,reopened_at_ms,revision
         FROM ask_previous_outcome WHERE request_id=?1",
    )?;
    let mut all = BTreeMap::new();
    for key in keys {
        let [ask]: [String; 1] = serde_json::from_str(key).map_err(super::json_error)?;
        let (attachments_revised_at_ms, parked_by_asker) =
            own.query_row([&ask], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let extras = AskExtras {
            parked_by_asker,
            attachments_revised_at_ms,
            previous: previous
                .query_row([&ask], |row| {
                    Ok(PreviousOutcome {
                        outcome: row.get(0)?,
                        answer: row.get(1)?,
                        at_ms: row.get(2)?,
                        note: row.get(3)?,
                        reopened_by: row.get(4)?,
                        reopened_at_ms: row.get(5)?,
                        revision: row.get(6)?,
                    })
                })
                .optional()?,
        };
        if extras != AskExtras::default() {
            all.insert(ask, extras);
        }
    }
    Ok(all)
}

/// Add one arrived question's extras to its rows, which are written already.
pub(super) fn arrive(tx: &Transaction<'_>, ask: &str, extras: &AskExtras) -> rusqlite::Result<()> {
    if let Some(at) = extras.attachments_revised_at_ms {
        tx.execute(
            "UPDATE ask_requests SET attachments_revised_at_ms=?2 WHERE request_id=?1",
            params![ask, at],
        )?;
    }
    if extras.parked_by_asker {
        tx.execute(
            "UPDATE ask_kept_for_later SET by='asker' WHERE request_id=?1",
            [ask],
        )?;
    }
    if let Some(p) = extras.previous.as_ref().filter(|p| p.is_known()) {
        tx.execute(
            "INSERT INTO ask_previous_outcome
             (request_id,outcome,answer,at_ms,note,reopened_by,reopened_at_ms,revision)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                ask,
                p.outcome,
                p.answer,
                p.at_ms,
                p.note,
                p.reopened_by,
                p.reopened_at_ms,
                p.revision
            ],
        )?;
    }
    Ok(())
}
