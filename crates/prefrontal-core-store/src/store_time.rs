//! The time that the store keeps of itself, so that a start can tell an older copy of it.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{change_feed::STORE_TIME_KEY, AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreTime {
    pub at: i64,
    /// The computer that wrote this, by the ID that the daemon gave it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub computer: Option<String>,
}

const READ: &str = "SELECT value_json FROM module_config WHERE key=?1";

fn decode(json: Option<String>) -> rusqlite::Result<Option<StoreTime>> {
    json.map(|json| {
        serde_json::from_str(&json)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    })
    .transpose()
}

pub(crate) fn write_store_time(conn: &Connection, time: &StoreTime) -> rusqlite::Result<()> {
    let value = serde_json::to_string(time)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    conn.execute(
        "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)
         ON CONFLICT(key) DO UPDATE SET value_json=?2,updated_at=?3",
        params![STORE_TIME_KEY, value, time.at],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn store_time(&self) -> Result<Option<StoreTime>, CoreStoreError> {
        self.with_read(|conn| {
            decode(
                conn.query_row(READ, [STORE_TIME_KEY], |row| row.get(0))
                    .optional()?,
            )
        })
    }

    /// Write `now` as the store's time, unless nothing changed since the count `noted`. Returns
    /// the count after this write for the next call. A computer without an ID keeps the one
    /// that is stored.
    pub fn note_store_time(
        &self,
        noted: Option<u64>,
        now: i64,
        computer: Option<&str>,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_conn(|conn| {
            if noted == Some(conn.total_changes()) {
                return Ok(None);
            }
            let computer = match computer {
                Some(own) => Some(own.to_owned()),
                None => decode(
                    conn.query_row(READ, [STORE_TIME_KEY], |row| row.get(0))
                        .optional()?,
                )?
                .and_then(|stored| stored.computer),
            };
            write_store_time(conn, &StoreTime { at: now, computer })?;
            Ok(Some(conn.total_changes()))
        })
    }
}
