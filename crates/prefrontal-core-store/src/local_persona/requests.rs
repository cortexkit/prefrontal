use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, PartialEq)]
pub enum RequestReceipt {
    NotRecorded,
    Conflict,
    Recorded(Value),
}

impl AlfonsoCoreStore {
    /// Reads committed receipts only. An absent receipt does not prevent a later write with the key.
    pub fn private_persona_request_status(
        &self,
        operation: &str,
        key: &str,
        params_digest: &str,
    ) -> Result<RequestReceipt, CoreStoreError> {
        self.with_read(|conn| replay(conn, operation, key, params_digest))
    }
}

pub(super) fn replay(
    conn: &Connection,
    operation: &str,
    key: &str,
    params_digest: &str,
) -> rusqlite::Result<RequestReceipt> {
    let found = conn
        .query_row(
            "SELECT params_digest,reply_json FROM private_persona_request
         WHERE operation=?1 AND request_key=?2",
            params![operation, key],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    match found {
        None => Ok(RequestReceipt::NotRecorded),
        Some((digest, _)) if digest != params_digest => Ok(RequestReceipt::Conflict),
        Some((_, reply)) => serde_json::from_str(&reply)
            .map(RequestReceipt::Recorded)
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            }),
    }
}

pub(super) fn record(
    conn: &Connection,
    operation: &str,
    key: &str,
    params_digest: &str,
    reply: &Value,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO private_persona_request (operation,request_key,params_digest,reply_json)
         VALUES (?1,?2,?3,?4)",
        params![operation, key, params_digest, reply.to_string()],
    )?;
    Ok(())
}
