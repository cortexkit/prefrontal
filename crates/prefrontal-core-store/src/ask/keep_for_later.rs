use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

use super::{refuse, AskRefusal, AskWriteError, ASK_NOT_FOUND, ASK_NOT_OPEN, ASK_NOT_USER_ASK};
use crate::AlfonsoCoreStore;

pub(crate) const UNSETTLED_SQL: &str = "a.answered_at IS NULL AND a.canceled_at IS NULL
    AND a.auto_proceeded_at IS NULL AND a.resolution IS NULL AND a.resolution_at IS NULL";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct KeptForLater {
    pub at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

pub enum KeepForLaterChange<'a> {
    Keep(Option<&'a str>),
    Clear,
}

impl AlfonsoCoreStore {
    pub fn set_ask_keep_for_later(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        at_ms: i64,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            crate::agent_move::ask_write(&tx, id)?;
            let Some((is_user, is_open)) = tx
                .query_row(
                    &format!("SELECT a.recipient_kind = 'user', ({UNSETTLED_SQL})
                        FROM ask_requests a WHERE a.request_id=?1"),
                    [id],
                    |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
                )
                .optional()?
            else {
                return Err(refuse(AskRefusal::new(ASK_NOT_FOUND, "No question with this id exists.")));
            };
            if !is_user {
                return Err(refuse(AskRefusal::new(ASK_NOT_USER_ASK, "Only a question to the person can be kept for later.")));
            }
            if !is_open {
                return Err(refuse(AskRefusal::new(ASK_NOT_OPEN, "This question is already answered or closed, so it can't be kept for later.")));
            }
            let kept = match change {
                KeepForLaterChange::Keep(note) => {
                    tx.execute(
                        "INSERT INTO ask_kept_for_later(request_id,at_ms,note) VALUES (?1,?2,?3)
                         ON CONFLICT(request_id) DO UPDATE SET at_ms=excluded.at_ms,note=excluded.note",
                        params![id, at_ms, note],
                    )?;
                    Some(KeptForLater { at_ms, note: note.map(str::to_owned) })
                }
                KeepForLaterChange::Clear => {
                    tx.execute("DELETE FROM ask_kept_for_later WHERE request_id=?1", [id])?;
                    None
                }
            };
            tx.commit()?;
            Ok(kept)
        })
    }
}

pub(super) fn add_to_projections_in(
    conn: &Connection,
    ids: &str,
    projections: &mut [Value],
) -> rusqlite::Result<()> {
    let mut statement = conn.prepare(
        "SELECT request_id,at_ms,note FROM ask_kept_for_later
         WHERE request_id IN (SELECT value FROM json_each(?1))",
    )?;
    let marks = statement
        .query_map([ids], |row| {
            Ok((
                row.get::<_, String>(0)?,
                KeptForLater {
                    at_ms: row.get(1)?,
                    note: row.get(2)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    for projection in projections {
        if let Some(mark) = projection["requestID"]
            .as_str()
            .and_then(|id| marks.get(id))
        {
            projection["kept_for_later"] = serde_json::to_value(mark).map_err(super::json_err)?;
        }
    }
    Ok(())
}
