//! Stable seat lookups by agent id. A shared seat can be re-keyed to a new
//! session while the agent id stays the same, so hub-era callers resolve the
//! member row without going through the member's current local residence.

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
