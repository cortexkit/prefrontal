//! Move live room authority with same-session residence imports.

use prefrontal_core::rooms::{
    framed_room_effect_id, RoomEventAuthor, RoomEventRecord, RoomIdentity,
};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;

use crate::{agent_registry::AgentResidence, AlfonsoCoreStore, CoreStoreError};

mod merge;

pub(crate) fn seat_key(agent: Option<&str>, identity: &RoomIdentity) -> String {
    match agent {
        Some(agent) => framed_room_effect_id("agent", &[agent]),
        None => framed_room_effect_id("session", &[&identity.harness, &identity.session_id]),
    }
}

pub(crate) fn address_key(
    conn: &Connection,
    room: &str,
    identity: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT member_key FROM room_members WHERE room_id=?1 AND harness=?2 AND session_id=?3",
        params![room, identity.harness, identity.session_id],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn set_seat_agent(
    conn: &Connection,
    room: &str,
    identity: &RoomIdentity,
    agent: Option<&str>,
    now: Option<i64>,
) -> rusqlite::Result<bool> {
    let Some(key) = address_key(conn, room, identity)? else {
        return Ok(false);
    };
    merge::remap(conn, room, &key, identity, agent, now)?;
    if agent.is_some() && key == seat_key(None, identity) {
        crate::room_hub::pending::promote(conn, room, &key, &seat_key(agent, identity))?;
    }
    Ok(true)
}

pub(crate) fn apply_hub_seat(
    conn: &Connection,
    room: &str,
    from: &RoomIdentity,
    to: &RoomIdentity,
    agent: &str,
    promote: bool,
    now: i64,
) -> rusqlite::Result<()> {
    let expected = seat_key((!promote).then_some(agent), from);
    if address_key(conn, room, from)?.as_deref() != Some(&expected) || (!promote && from == to) {
        return Ok(());
    }
    if from != to {
        record_alias(conn, from, agent)?;
    }
    merge::remap(conn, room, &expected, to, Some(agent), Some(now))?;
    if promote {
        crate::room_hub::pending::promote(conn, room, &expected, &seat_key(Some(agent), to))?;
    }
    if from != to {
        conn.execute(
            "UPDATE rooms SET created_by_harness=?4,created_by_session_id=?5
           WHERE room_id=?1 AND created_by_harness=?2 AND created_by_session_id=?3",
            params![
                room,
                from.harness,
                from.session_id,
                to.harness,
                to.session_id
            ],
        )?;
    }
    Ok(())
}

fn record_alias(conn: &Connection, identity: &RoomIdentity, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO room_residence_alias(harness,session_id,agent_id) VALUES (?1,?2,?3)
         ON CONFLICT(harness,session_id) DO UPDATE SET agent_id=excluded.agent_id",
        params![identity.harness, identity.session_id, agent],
    )?;
    Ok(())
}

/// SQL identifiers are supplied only by store queries. Registry readers compare
/// stable author ids; only unregistered guest seats fall back to their address.
pub(crate) fn authored_by_member_sql(event: &str, member: &str) -> String {
    let agent = event_author_agent_sql(event);
    format!(
        "(({member}.agent_id IS NOT NULL AND {member}.agent_id IS {agent})
          OR ({member}.agent_id IS NULL AND coalesce({event}.author_agent_id,'')=''
              AND {event}.author_harness IS {member}.harness
              AND {event}.author_session_id IS {member}.session_id))"
    )
}

pub(crate) fn event_author_agent_sql(event: &str) -> String {
    format!(
        "nullif(coalesce({event}.author_agent_id,
            (SELECT author.agent_id FROM room_members author
             WHERE author.room_id={event}.room_id AND author.harness={event}.author_harness
               AND author.session_id={event}.author_session_id),
            (SELECT alias.agent_id FROM room_residence_alias alias
             WHERE alias.harness={event}.author_harness AND alias.session_id={event}.author_session_id)), '')"
    )
}

pub(crate) fn event_author_agent(
    conn: &Connection,
    room: &str,
    seq: i64,
) -> rusqlite::Result<Option<String>> {
    let agent = event_author_agent_sql("e");
    conn.prepare_cached(&format!(
        "SELECT {agent} FROM room_events e WHERE room_id=?1 AND seq=?2"
    ))?
    .query_row(params![room, seq], |r| r.get(0))
    .optional()
    .map(Option::flatten)
}

pub(crate) fn author_agent(
    conn: &Connection,
    room: &str,
    author: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT COALESCE(
            (SELECT agent_id FROM room_members WHERE room_id=?1 AND harness=?2 AND session_id=?3),
            (SELECT agent_id FROM room_residence_alias WHERE harness=?2 AND session_id=?3))",
        params![room, author.harness, author.session_id],
        |r| r.get(0),
    )
}

/// Resolve only proven residence aliases, and only to a seat in the same room.
/// Historical envelopes stay untouched; folds and reply addressing need the
/// current seat identity rather than the transport that authored an old event.
#[derive(PartialEq, Eq)]
pub(crate) struct EventProjection {
    aliases: BTreeMap<RoomIdentity, (RoomIdentity, String)>,
    has_pending_alias: bool,
}
impl EventProjection {
    pub(crate) fn load(conn: &Connection, room: &str) -> rusqlite::Result<Self> {
        let aliases: BTreeMap<RoomIdentity, (RoomIdentity, String)> = conn
            .prepare_cached(
                "SELECT a.harness,a.session_id,m.harness,m.session_id,a.agent_id
             FROM room_members m JOIN room_residence_alias a
               ON a.agent_id=m.agent_id AND (a.session_id=m.session_id OR a.harness=?2)
             WHERE m.room_id=?1",
            )?
            .query_map(
                params![room, prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS],
                |r| {
                    Ok((
                        RoomIdentity::new(r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                        (
                            RoomIdentity::new(r.get::<_, String>(2)?, r.get::<_, String>(3)?),
                            r.get::<_, String>(4)?,
                        ),
                    ))
                },
            )?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            has_pending_alias: aliases.keys().any(RoomIdentity::is_pending_seat),
            aliases,
        })
    }

    pub(crate) fn aliases(&self) -> impl Iterator<Item = (&RoomIdentity, &RoomIdentity, &str)> {
        self.aliases
            .iter()
            .map(|(alias, (current, agent))| (alias, current, agent.as_str()))
    }

    pub(crate) fn event(&self, event: RoomEventRecord) -> RoomEventRecord {
        self.project_event(event, |_| true)
    }

    pub(crate) fn pending_seat_event(&self, event: RoomEventRecord) -> RoomEventRecord {
        if self.has_pending_alias {
            self.project_event(event, RoomIdentity::is_pending_seat)
        } else {
            event
        }
    }

    pub(crate) fn event_without_pending_seat_aliases(
        &self,
        event: RoomEventRecord,
    ) -> RoomEventRecord {
        self.project_event(event, |identity| !identity.is_pending_seat())
    }

    fn project_event(
        &self,
        mut event: RoomEventRecord,
        compatible: fn(&RoomIdentity) -> bool,
    ) -> RoomEventRecord {
        if let Some(identity) = event.author.as_member_key().filter(compatible) {
            if let Some((current, _)) = self.aliases.get(&identity) {
                event.author = RoomEventAuthor::member(current);
            }
        }
        if let Some(value) = event.body.get_mut("target") {
            self.target(value, compatible);
        }
        if let Some(value) = event.body.get_mut("memberKey") {
            if let Ok(identity) = serde_json::from_value::<RoomIdentity>(value.clone()) {
                if compatible(&identity) {
                    if let Some((_, agent)) = self.aliases.get(&identity) {
                        *value = serde_json::json!({"agent_id":agent});
                    }
                }
            }
        }
        if let Some(mentions) = event
            .body
            .get_mut("mentions")
            .and_then(|v| v.as_array_mut())
        {
            for value in mentions {
                self.target(value, compatible);
            }
        }
        if let Some(hands) = event
            .body
            .get_mut("queuedHands")
            .and_then(|v| v.as_array_mut())
        {
            for hand in hands {
                if let Some(value) = hand.get_mut("raiser") {
                    self.target(value, compatible);
                }
            }
        }
        event
    }
    fn target(&self, value: &mut serde_json::Value, compatible: fn(&RoomIdentity) -> bool) {
        let Ok(identity) = serde_json::from_value::<RoomIdentity>(value.clone()) else {
            return;
        };
        if compatible(&identity) {
            if let Some((current, _)) = self.aliases.get(&identity) {
                value["harness"] = serde_json::json!(current.harness);
                value["sessionId"] = serde_json::json!(current.session_id);
            }
        }
    }
}

pub(crate) fn follow_residence(
    conn: &Connection,
    agent_id: &str,
    old_harness: &str,
    old_address: &str,
    destination: &AgentResidence,
) -> rusqlite::Result<()> {
    if old_harness == destination.harness.as_str() {
        return Ok(());
    }
    let Some(session) = crate::residence_session::address_session_text(old_address) else {
        return Ok(());
    };
    if crate::residence_session::address_session_text(&destination.address_json).as_deref()
        != Some(session.as_str())
    {
        return Ok(());
    }
    migrate(
        conn,
        agent_id,
        old_harness,
        destination.harness.as_str(),
        &session,
    )
}

pub(crate) fn follow_flip(
    conn: &Connection,
    flip: &crate::agent_registry::ResidenceFlipRow,
) -> rusqlite::Result<()> {
    if let (Some(harness), Some(address)) =
        (flip.source_harness, flip.source_address_json.as_deref())
    {
        let fonso: bool = conn.query_row(
            concat!(
                "SELECT role IN ",
                crate::agent_registry::fonso_roles_sql!(),
                " FROM agent WHERE agent_id=?1"
            ),
            [&flip.agent_id],
            |r| r.get(0),
        )?;
        if fonso {
            follow_residence(
                conn,
                &flip.agent_id,
                harness.as_str(),
                address,
                &AgentResidence {
                    machine_id: flip.destination_machine_id.clone(),
                    harness: flip.destination_harness,
                    address_json: flip.destination_address_json.clone(),
                    epoch: flip.starting_epoch + 1,
                    state: crate::agent_registry::ResidenceState::Live,
                },
            )?;
        }
    }
    Ok(())
}

fn migrate(
    conn: &Connection,
    agent: &str,
    old: &str,
    new: &str,
    session: &str,
) -> rusqlite::Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_members JOIN rooms USING(room_id) WHERE harness=?1 AND session_id=?2 AND hub_mode='local')
            OR EXISTS(SELECT 1 FROM rooms WHERE created_by_harness=?1 AND created_by_session_id=?2 AND hub_mode='local')",
        params![old, session],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(());
    }
    let previous = RoomIdentity::new(old, session);
    let destination = RoomIdentity::new(new, session);
    record_alias(conn, &previous, agent)?;
    let seats = conn
        .prepare_cached(
            "SELECT room_id,member_key FROM room_members JOIN rooms USING(room_id) WHERE session_id=?1 AND harness=?2 AND hub_mode='local'",
        )?
        .query_map(params![session, old], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (room, key) in seats {
        merge::remap(conn, &room, &key, &destination, Some(agent), None)?;
    }
    // Room hand obligations can outlive a member row. Preserve their route
    // transfer as well as the addresses handled by the member merge.
    conn.execute(
        "UPDATE room_hand_obligation SET harness=?2 WHERE harness=?1 AND session_id=?3
            AND room_id IN (SELECT room_id FROM rooms WHERE hub_mode='local')",
        params![old, new, session],
    )?;
    conn.execute("UPDATE rooms SET created_by_harness=?2 WHERE created_by_harness=?1 AND created_by_session_id=?3 AND hub_mode='local'", params![old,new,session])?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Re-resolve retained room-wait events after a residence import. Extra
    /// continuation fields are preserved; only identity-bearing fields change.
    pub fn project_room_event_identities(
        &self,
        room: &str,
        events: &mut [serde_json::Value],
    ) -> Result<(), CoreStoreError> {
        if events.is_empty() {
            return Ok(());
        }
        self.with_read(|conn| {
            let projection = EventProjection::load(conn, room)?;
            for value in events {
                if let Ok(event) = serde_json::from_value::<RoomEventRecord>(value.clone()) {
                    let stamped = conn.query_row(
                        "SELECT author_agent_id IS NOT NULL FROM room_events WHERE room_id=?1 AND seq=?2",
                        params![room,event.seq], |r| r.get::<_, bool>(0),
                    ).optional()?.unwrap_or(false);
                    if stamped {
                        continue;
                    }
                    let event = projection.event(event);
                    value["author"] =
                        serde_json::to_value(event.author).expect("event author serializes");
                    value["body"] = event.body;
                }
            }
            Ok(())
        })
    }

    /// Recover same-session imports committed before room identities followed residence.
    pub fn repair_room_residence_identities(&self) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let heads = tx.prepare(
                "SELECT agent_id,residence_harness,residence_address_json FROM agent
                 WHERE role='head' AND terminal_reason IS NULL AND residence_state='live'"
            )?.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut repaired = 0;
            for (agent,new,address) in heads {
                let Some(session) = crate::residence_session::address_session_text(&address) else { continue };
                let has_current: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM room_members WHERE harness=?1 AND session_id=?2)
                        OR EXISTS(SELECT 1 FROM rooms WHERE created_by_harness=?1 AND created_by_session_id=?2)",
                    params![new,session], |r| r.get(0),
                )?;
                if has_current { continue }
                let old = tx.prepare(
                    "SELECT harness FROM room_members WHERE session_id=?1 AND harness!=?2
                     AND (harness IN ('opencode','pi','broca') OR harness IN (SELECT value FROM json_each(?4)))
                     AND (agent_id=?3 OR agent_id IS NULL)
                     UNION SELECT created_by_harness FROM rooms WHERE created_by_session_id=?1 AND created_by_harness!=?2
                     AND (created_by_harness IN ('opencode','pi','broca') OR created_by_harness IN (SELECT value FROM json_each(?4)))"
                )?.query_map(params![session,new,agent,serde_json::json!(crate::agent_registry::THALAMUS_RUNNER_HEAD_HARNESSES).to_string()], |r| r.get::<_,String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for old in old {
                    let owned_elsewhere: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id!=?1 AND terminal_reason IS NULL
                         AND residence_harness=?2 AND json_extract(residence_address_json,'$.session')=?3)",
                        params![agent,old,session], |r|r.get(0),
                    )?;
                    if owned_elsewhere { continue }
                    migrate(&tx,&agent,&old,&new,&session)?;
                    repaired += 1;
                }
            }
            tx.commit()?;
            Ok(repaired)
        })
    }
}

#[cfg(test)]
#[path = "room_residence_identity_tests.rs"]
mod tests;
