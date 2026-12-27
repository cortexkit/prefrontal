use std::collections::HashSet;

use rusqlite::{params, Connection, OptionalExtension};

use super::{framed_room_effect_id, repair};
use crate::user_notice::own::{room_resolution, write_room_notice, RoomIncidentNotice};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

// Store-wide conditions share the incident counter table, but never look up a room title.
const COMPUTER_SCOPE: &str = "";

#[derive(Clone, Copy)]
pub(super) enum ComputerFault {
    BoxIdentity,
    HubNotGranted,
    OutboxOrigin,
}

impl ComputerFault {
    fn kind(self) -> &'static str {
        match self {
            Self::BoxIdentity => "box_identity",
            Self::HubNotGranted => "hub_not_granted",
            Self::OutboxOrigin => "outbox_origin",
        }
    }

    pub(super) fn raise(self, tx: &Connection, now: i64) -> rusqlite::Result<()> {
        raise(tx, COMPUTER_SCOPE, self.kind(), now, || {
            Ok(match self {
                Self::BoxIdentity => RoomIncidentNotice::Identity,
                Self::HubNotGranted => RoomIncidentNotice::NotAllowed,
                Self::OutboxOrigin => RoomIncidentNotice::Stuck,
            })
        })
    }

    pub(super) fn clear(self, tx: &Connection, now: i64) -> rusqlite::Result<()> {
        clear_incident(tx, COMPUTER_SCOPE, self.kind(), now)
    }

    pub(super) fn active(self, tx: &Connection) -> rusqlite::Result<bool> {
        tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_hub_incident WHERE room_id=?1 AND fault=?2 AND active)",
            params![COMPUTER_SCOPE, self.kind()],
            |r| r.get(0),
        )
    }
}

fn key(room: &str, fault: &str, incident: i64) -> String {
    framed_room_effect_id("room_hub", &[room, fault, &incident.to_string()])
}

pub(super) fn clear_incident(
    tx: &Connection,
    room_id: &str,
    fault: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let incident = tx
        .query_row(
            "UPDATE room_hub_incident SET active=0 WHERE room_id=?1 AND fault=?2 AND active=1
             RETURNING incident",
            params![room_id, fault],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(incident) = incident {
        resolve_notice(tx, &key(room_id, fault, incident), now)?;
    }
    Ok(())
}

fn resolve_notice(tx: &Connection, key: &str, now: i64) -> rusqlite::Result<()> {
    let (resolution, words) = room_resolution();
    let words = serde_json::to_string(&words).map_err(|_| rusqlite::Error::InvalidQuery)?;
    tx.execute(
        "UPDATE user_notice SET resolved_at=?2, resolution=?3,
         words_json=json_set(words_json,'$.resolution',json(?4)),
         state=CASE WHEN state='dismissed' THEN state ELSE 'resolved' END
         WHERE sender_kind='module' AND sender_id='prefrontal' AND key=?1 AND resolved_at IS NULL",
        params![key, now, resolution, words],
    )?;
    Ok(())
}

pub(super) fn raise_incident(
    tx: &Connection,
    room_id: &str,
    fault: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if matches!(fault, "stuck" | "damaged" | "gapped" | "collided") && repair::active(tx, room_id)?
    {
        // The repair's final notice reports replay failures once, by room title.
        return Ok(());
    }
    raise(tx, room_id, fault, now, || {
        let room_title: String = tx
            .query_row("SELECT title FROM rooms WHERE room_id=?1", [room_id], |r| {
                r.get(0)
            })
            .optional()?
            .unwrap_or_else(|| room_id.to_owned());
        Ok(match fault {
            "residence" => RoomIncidentNotice::HoldsPosts(room_title),
            "damaged" => RoomIncidentNotice::Damaged(room_title),
            _ => RoomIncidentNotice::GetsNothing(room_title),
        })
    })
}

fn raise(
    tx: &Connection,
    room_id: &str,
    fault: &str,
    now: i64,
    notice: impl FnOnce() -> rusqlite::Result<RoomIncidentNotice>,
) -> rusqlite::Result<()> {
    let incident = tx
        .query_row(
            "INSERT INTO room_hub_incident(room_id,fault,incident,active) VALUES (?1,?2,1,1)
             ON CONFLICT(room_id,fault) DO UPDATE SET incident=incident+1,active=1 WHERE active=0
             RETURNING incident",
            params![room_id, fault],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(incident) = incident {
        write_room_notice(tx, Some(key(room_id, fault, incident)), notice()?, now)?;
        tracing::warn!(
            room_id,
            fault,
            incident,
            "shared rooms: raised a hub fault alert"
        );
    }
    Ok(())
}

/// Older passes cleared the incident without resolving the alert. Match open alerts
/// against the active episodes in one snapshot, including any earlier episodes of a
/// fault that is active again. An episode key never becomes active again after clearing.
pub(super) fn resolve_inactive(store: &AlfonsoCoreStore, now: i64) -> Result<(), CoreStoreError> {
    let stale = store.with_read(|conn| {
        let mut open: HashSet<String> = conn
            .prepare_cached(
                "SELECT key FROM user_notice WHERE sender_kind='module' AND sender_id='prefrontal'
                 AND key IS NOT NULL AND key GLOB 'room_hub:*' AND resolved_at IS NULL",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        if !open.is_empty() {
            let mut active = conn.prepare_cached(
                "SELECT room_id,fault,incident FROM room_hub_incident WHERE active=1",
            )?;
            let mut rows = active.query([])?;
            while let Some(row) = rows.next()? {
                let (room, fault): (String, String) = (row.get(0)?, row.get(1)?);
                open.remove(&key(&room, &fault, row.get(2)?));
            }
        }
        Ok(open)
    })?;
    if !stale.is_empty() {
        store.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for key in stale {
                resolve_notice(&tx, &key, now)?;
            }
            tx.commit()
        })?;
    }
    Ok(())
}
