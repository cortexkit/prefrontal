use rusqlite::{params, Connection, OptionalExtension};

mod carry;
#[cfg(test)]
mod tests;

pub use carry::carry;
#[cfg(test)]
pub(crate) use carry::plan_variant;

pub const CODE: &str = "accepted_before_exchange";
pub const MESSAGE: &str = "This request was already accepted before a restore, or its undo, replaced this computer's data. It may have taken effect, so it isn't done again.";

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
pub(crate) const RETENTION_MS: i64 = 30 * DAY_MS;

impl crate::AlfonsoCoreStore {
    /// Check for a hire reply copied from the leaving store before preparing dependencies.
    /// Registration checks again under the transaction that admits a new hire.
    pub fn exchanged_hire_reply(
        &self,
        key: &str,
    ) -> Result<Option<crate::hire_request::HireReply>, crate::CoreStoreError> {
        self.with_conn(|conn| hire_reply(conn, key))
    }
}

pub(crate) fn hire_reply(
    conn: &Connection,
    key: &str,
) -> rusqlite::Result<Option<crate::hire_request::HireReply>> {
    use crate::hire_request::HireReply;
    match lookup(conn, "hire", key)? {
        Some(Accepted::Unknown) => Ok(Some(HireReply::refused(CODE))),
        Some(Accepted::Exact(reply)) => serde_json::from_str(&reply)
            .map(Some)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error))),
        None => Ok(None),
    }
}

/// A row without an exact reply still prevents the request from running again.
#[derive(Debug, PartialEq, Eq)]
pub enum Accepted {
    Unknown,
    Exact(String),
}

fn read_reply(row: &rusqlite::Row<'_>) -> rusqlite::Result<Accepted> {
    Ok(match row.get(0)? {
        Some(reply) => Accepted::Exact(reply),
        None => Accepted::Unknown,
    })
}

pub(crate) fn lookup(
    conn: &Connection,
    family: &str,
    key: &str,
) -> rusqlite::Result<Option<Accepted>> {
    conn.prepare_cached("SELECT reply_json FROM accepted_before WHERE family=?1 AND key=?2")?
        .query_row(params![family, key], read_reply)
        .optional()
}

pub(crate) fn lookup_peer(
    conn: &Connection,
    harness: &str,
    session: &str,
    send_id: &str,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT 1 FROM accepted_before WHERE family='peer' AND key=json_array(?1,?2,?3)",
    )?
    .exists(params![harness, session, send_id])
}

pub(crate) fn guard_peer_replay(
    conn: &Connection,
    harness: &str,
    session: &str,
    key: &str,
) -> rusqlite::Result<()> {
    if lookup_peer(conn, harness, session, key)? {
        return Err(crate::StoreRefusal::AcceptedBeforeExchange.error());
    }
    Ok(())
}

pub(crate) fn peer_error(
    error: crate::CoreStoreError,
) -> prefrontal_core::peer_messages::store::PeerMessageStoreError {
    use prefrontal_core::peer_messages::store::PeerMessageStoreError;
    if error.refusal() == Some(crate::StoreRefusal::AcceptedBeforeExchange) {
        PeerMessageStoreError::AcceptedBeforeExchange
    } else {
        PeerMessageStoreError::Storage(error.to_string())
    }
}

pub(crate) fn lookup_launch(conn: &Connection, parent: &str, key: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT 1 FROM accepted_before WHERE family='launch' AND key=json_array(?1,?2)",
    )?
    .exists(params![parent, key])
}

pub(crate) fn lookup_room(
    conn: &Connection,
    room: &str,
    caller: &str,
    send_id: &str,
) -> rusqlite::Result<Option<Accepted>> {
    conn.prepare_cached(
        "SELECT reply_json FROM accepted_before WHERE family='room' AND key=json_array(?1,?2,?3)",
    )?
    .query_row(params![room, caller, send_id], read_reply)
    .optional()
}

pub(crate) fn handoff_replay(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    Ok(lookup(conn, "handoff", key)?.is_some())
}

pub(crate) fn operator_room_create_reply(
    conn: &Connection,
    send_id: &str,
) -> rusqlite::Result<Option<serde_json::Value>> {
    // The operator does not have the created room's ID when retrying a create.
    conn.prepare_cached(
        "SELECT json_object('reply',json(reply_json)) FROM accepted_before
         WHERE family='room' AND json_extract(key,'$[1]')='operator_room_create'
           AND json_extract(key,'$[2]')=?1 LIMIT 1",
    )?
    .query_row([send_id], |row| {
        let reply: String = row.get(0)?;
        serde_json::from_str(&reply)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    })
    .optional()
}

pub(crate) fn launch_error(
    error: crate::CoreStoreError,
) -> prefrontal_core::manager::store::ManagerStoreError {
    prefrontal_core::manager::store::ManagerStoreError(
        if error.refusal() == Some(crate::StoreRefusal::AcceptedBeforeExchange) {
            CODE.into()
        } else {
            error.to_string()
        },
    )
}

pub(crate) fn guard_launch_replay(
    conn: &Connection,
    has_receipt: bool,
    parent: &str,
    key: &str,
) -> rusqlite::Result<()> {
    if !has_receipt && lookup_launch(conn, parent, key)? {
        return Err(crate::StoreRefusal::AcceptedBeforeExchange.error());
    }
    Ok(())
}
