//! On which computer the author of a room post was when it wrote the post.

use super::*;
use crate::agent_registry::LocalMachineIdSource;
use crate::room_hub::{event_writer_box, is_box_id};

/// A computer under the id that `agent.details` and phone notifications use for
/// it. The name is there only when this store already knows it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RoomPostComputer {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// What one page of a room needs to name the computers of its posts.
pub(super) struct PostComputers {
    room_id: String,
    /// The members that are people. A person can write from any device, so a
    /// path in their post isn't one of the computer that stored the post.
    people: Vec<RoomIdentity>,
    /// Set for a room that exists on this computer only.
    this_computer: Option<String>,
    /// Read when the first post needs them, so that a page without posts
    /// doesn't read them.
    names: Option<BTreeMap<String, String>>,
}

impl PostComputers {
    pub(super) fn load(
        conn: &Connection,
        room_id: &str,
        members: &[RoomMemberRecord],
        source: LocalMachineIdSource,
    ) -> rusqlite::Result<Self> {
        let this_computer = match source {
            LocalMachineIdSource::Daemon(id) if is_box_id(&id) => {
                // The posts of a store that was copied from another computer
                // were written there. Such a store holds the other one's id.
                let local: Option<bool> = conn
                    .prepare_cached(
                        "SELECT r.hub_mode='local' AND coalesce(h.box_id,?2)=?2
                         FROM rooms r CROSS JOIN room_hub_store h WHERE r.room_id=?1",
                    )?
                    .query_row(params![room_id, id], |row| row.get(0))
                    .optional()?;
                (local == Some(true)).then_some(id)
            }
            _ => None,
        };
        let people = members
            .iter()
            .filter(|member| member.role == RoomMemberRole::Human)
            .map(|member| member.identity.clone())
            .chain([operator_identity()])
            .collect();
        Ok(Self {
            room_id: room_id.to_owned(),
            people,
            this_computer,
            names: None,
        })
    }

    /// `event_id` is the row's stored id. A row without one was written here if
    /// the room never left this computer; every row that came through the hub
    /// has one, and keeps it in a room that a repair made local again.
    pub(super) fn of(
        &mut self,
        conn: &Connection,
        event: &RoomEventRecord,
        event_id: Option<&str>,
    ) -> rusqlite::Result<Option<RoomPostComputer>> {
        let by_an_agent = event
            .author
            .as_member_key()
            .is_some_and(|author| !self.people.contains(&author));
        if event.kind != RoomEventKind::Post || !by_an_agent {
            return Ok(None);
        }
        let id = match event_id {
            Some(event_id) => event_writer_box(&self.room_id, event_id),
            None => self.this_computer.as_deref(),
        };
        let Some(id) = id else {
            return Ok(None);
        };
        if self.names.is_none() {
            self.names = Some(crate::entorhinal_residence::computer_names(conn)?);
        }
        Ok(Some(RoomPostComputer {
            id: id.to_owned(),
            name: self.names.as_ref().and_then(|names| names.get(id)).cloned(),
        }))
    }
}
