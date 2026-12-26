//! Stable seat lookups by agent id. A shared seat can be re-keyed to a new
//! session while the agent id stays the same, so hub-era callers resolve the
//! member row without going through the member's current local residence. The
//! stage's holder is looked up here, too.

use super::*;

impl AlfonsoCoreStore {
    /// Read the seat for a stable agent id without resolving its local residence.
    pub fn room_member_by_agent_id(
        &self,
        room_id: &str,
        agent_id: &str,
    ) -> Result<Option<RoomMemberRecord>, RoomStoreError> {
        self.with_read(|conn| load_member_by_agent_id(conn, room_id, agent_id))
            .map_err(err)
    }

    /// Find a seated agent by a previous seat address recorded by a re-key.
    pub fn room_member_agent_by_prior_address(
        &self,
        room_id: &str,
        identity: &RoomIdentity,
    ) -> Result<Option<String>, RoomStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT a.agent_id FROM room_residence_alias a JOIN room_members m USING (agent_id)
             WHERE m.room_id=?1 AND a.harness=?2 AND a.session_id=?3",
                params![room_id, identity.harness, identity.session_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }
}

/// Whether `member` is the one the stage was granted to at `holder`.
///
/// While a shared record is applied, only the seats that the room's records
/// made count. The registry says who is at an address on this computer now, so
/// two computers could judge the same record differently, and one of them would
/// then lack an event and its number.
pub(super) fn stage_holder_matches_member(
    conn: &Connection,
    room_id: &str,
    holder: &RoomIdentity,
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let resident = if hub_apply::is_replaying() {
        None
    } else {
        live_agent_id_for_residence(conn, holder)?
    };
    let Some(holder_member) = (match resident {
        Some(agent_id) => load_member_by_agent_id(conn, room_id, &agent_id)?,
        None => load_member_by_residence(conn, room_id, holder, false)?,
    }) else {
        return Ok(false);
    };
    Ok(match (&holder_member.agent_id, &member.agent_id) {
        (Some(holder_agent_id), Some(member_agent_id)) => holder_agent_id == member_agent_id,
        (None, None) => holder_member.identity == member.identity,
        _ => false,
    })
}
