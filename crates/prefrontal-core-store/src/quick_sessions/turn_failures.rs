use super::*;
use crate::user_notice::system::clip;

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct RecordedFailure {
    run_id: String,
    #[serde(flatten)]
    pub(super) failure: FleetLastTurnFailure,
}

pub(super) fn read_failure(row: &Row<'_>, col: usize) -> rusqlite::Result<Option<RecordedFailure>> {
    row.get::<_, Option<String>>(col)?
        .map(|json| {
            serde_json::from_str(&json).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    col,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()
}

impl AlfonsoCoreStore {
    pub fn quick_session_for_turn_read(
        &self,
        id: &str,
    ) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("{SELECT} WHERE id=?1 AND delete_request_key IS NULL AND delete_step=0"),
                [id],
                decode,
            )
            .optional()
        })
    }

    /// Record a failed turn, or clear the streak after a completed turn.
    /// Return a watch version only when a visible row changed.
    pub fn record_quick_session_turn_end(
        &self,
        id: &str,
        run_id: &str,
        failure: Option<(&str, &str)>,
        at_ms: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let current = tx
                .query_row(
                    "SELECT opened,last_turn_failure_json FROM quick_sessions
                     WHERE id=?1 AND delete_request_key IS NULL AND delete_step=0",
                    [id],
                    |row| Ok((row.get::<_, bool>(0)?, read_failure(row, 1)?)),
                )
                .optional()?;
            let Some((opened, current)) = current else {
                return Ok(None);
            };
            let next = match failure {
                Some((code, message)) => {
                    let in_a_row = match current {
                        Some(record) if record.run_id == run_id => return Ok(None),
                        Some(record) => record.failure.in_a_row.saturating_add(1),
                        None => 1,
                    };
                    let record = RecordedFailure {
                        run_id: run_id.to_owned(),
                        failure: FleetLastTurnFailure {
                            at_ms,
                            code: code.to_owned(),
                            message: clip(message, 300),
                            in_a_row,
                        },
                    };
                    Some(serde_json::to_string(&record).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?)
                }
                None if current.is_some() => None,
                None => return Ok(None),
            };
            tx.execute(
                "UPDATE quick_sessions SET last_turn_failure_json=?2 WHERE id=?1",
                params![id, next],
            )?;
            let version = opened.then(|| next_version(&tx)).transpose()?;
            tx.commit()?;
            Ok(version)
        })
    }
}
