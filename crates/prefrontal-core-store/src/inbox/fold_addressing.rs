use std::collections::{hash_map::Entry, HashMap, HashSet};

use prefrontal_core::rooms::{
    CadenceMember, CadencePost, RoomIdentity, RoomKind, RoomMemberRecord, RoomMemberRole,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use super::FoldIdentity;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(super) struct FoldAddressing {
    mode: RoomKind,
    members: Vec<RoomMemberRecord>,
    live_agents: HashSet<String>,
    candidates: Vec<usize>,
}

impl FoldAddressing {
    pub(super) fn load(c: &Connection, fold: &FoldIdentity) -> rusqlite::Result<Self> {
        let mode: Option<String> = c
            .query_row(
                "SELECT mode FROM rooms WHERE room_id=?1",
                [&fold.room_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(mode) = mode else {
            return Ok(Self {
                mode: RoomKind::Meeting,
                members: Vec::new(),
                live_agents: HashSet::new(),
                candidates: Vec::new(),
            });
        };
        let members = crate::rooms::load_members(c, &fold.room_id)?;
        let mut live_agents = HashSet::new();
        let mut candidates = Vec::new();
        for (index, member) in members.iter().enumerate() {
            if let Some(agent) = &member.agent_id {
                let live = c.query_row("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)", [agent], |row| row.get::<_, bool>(0))?;
                if live {
                    live_agents.insert(agent.clone());
                    candidates.push(index);
                }
            }
        }
        Ok(Self {
            mode: if mode == "channel" {
                RoomKind::Channel
            } else {
                RoomKind::Meeting
            },
            members,
            live_agents,
            candidates,
        })
    }

    pub(super) fn addressed(
        &self,
        c: &Connection,
        fold: &FoldIdentity,
        seq: i64,
        body: &Value,
    ) -> rusqlite::Result<bool> {
        if !self.live_agents.contains(&fold.agent_id) {
            return Ok(false);
        }
        let Some(author) = event_author(c, &fold.room_id, seq)? else {
            return Ok(false);
        };
        let reply = body["replyToSeq"].as_i64();
        let parent_author = if self.mode == RoomKind::Channel {
            reply
                .map(|parent| event_author(c, &fold.room_id, parent))
                .transpose()?
                .flatten()
        } else {
            None
        };
        let post = CadencePost {
            seq,
            author: &author,
            author_is_chair: self
                .members
                .iter()
                .any(|member| member.identity == author && member.role == RoomMemberRole::Chair),
            room_mode: self.mode,
            reply_to_author: parent_author.as_ref(),
            text: body["text"].as_str().unwrap_or_default(),
            // Cadence only needs to know whether this is a reply for the wake decision.
            thread_root: reply,
            urgent: body["urgent"].as_bool().unwrap_or(false),
        };
        let candidates = self
            .candidates
            .iter()
            .map(|&index| &self.members[index])
            .collect::<Vec<_>>();
        let (mentions, broadcast) = if body.get("via_flow").is_some() {
            (
                body["mentions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|target| {
                        Some(RoomIdentity::new(
                            target["harness"].as_str()?,
                            target["sessionId"].as_str()?,
                        ))
                    })
                    .collect::<Vec<_>>(),
                false,
            )
        } else {
            post.canonical_mentions_with(&candidates, crate::rooms::canonical_room_mention_name)
        };
        let readers = self
            .members
            .iter()
            .filter(|member| member.agent_id.as_deref() == Some(&fold.agent_id));
        let wakes = |member: &RoomMemberRecord, participants: &[RoomIdentity]| {
            post.addressing_with_mention(
                &CadenceMember {
                    record: member,
                    resolves_to_live_agent: true,
                },
                participants,
                self.mode,
                mentions.contains(&member.identity),
                broadcast,
            )
            .wakes(post.urgent)
        };
        // A named mention does not need any thread history.
        if readers.clone().any(|member| wakes(member, &[])) {
            return Ok(true);
        }
        if let Some(parent) = reply.filter(|_| self.mode == RoomKind::Meeting) {
            for member in readers.filter(|member| member.identity != author) {
                let reader = &member.identity;
                if meeting_thread_includes(c, &fold.room_id, seq, parent, reader)?
                    && wakes(member, std::slice::from_ref(reader))
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

fn event_author(c: &Connection, room: &str, seq: i64) -> rusqlite::Result<Option<RoomIdentity>> {
    c.query_row(
        "SELECT author_harness,author_session_id FROM room_events INDEXED BY sqlite_autoindex_room_events_1 WHERE room_id=?1 AND seq=?2 AND kind='post' AND author_harness IS NOT NULL AND author_session_id IS NOT NULL",
        params![room, seq], |row| Ok(RoomIdentity::new(row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    ).optional()
}

fn meeting_thread_includes(
    c: &Connection,
    room: &str,
    seq: i64,
    parent: i64,
    reader: &RoomIdentity,
) -> rusqlite::Result<bool> {
    let mut parent_query = c.prepare_cached(
        "SELECT json_extract(body_json,'$.replyToSeq') FROM room_events INDEXED BY sqlite_autoindex_room_events_1
         WHERE room_id=?1 AND seq=?2 AND seq<=?3 AND kind='post' AND hub_state IS NULL",
    )?;
    let mut roots = HashMap::new();
    let mut root_of = |mut cursor| -> rusqlite::Result<i64> {
        let mut path = Vec::new();
        while let Entry::Vacant(entry) = roots.entry(cursor) {
            // A repeated key ends a cycle. Remember the final root for every
            // hop so sibling replies do not re-read their shared ancestors.
            entry.insert(cursor);
            path.push(cursor);
            let Some(next) = parent_query
                .query_row(params![room, cursor, seq], |row| {
                    row.get::<_, Option<i64>>(0)
                })
                .optional()?
                .flatten()
            else {
                break;
            };
            cursor = next;
        }
        let root = roots[&cursor];
        roots.extend(path.into_iter().map(|hop| (hop, root)));
        Ok(root)
    };
    let root = root_of(parent)?;

    // A sibling reply also counts as participation. Only the reader's posts
    // can establish that, so seek by author rather than scanning room history.
    let mut posts = c.prepare_cached(
        "SELECT seq FROM room_events INDEXED BY room_events_author_signal_idx
         WHERE room_id=?1 AND author_harness=?2 AND author_session_id=?3
           AND kind='post' AND seq<=?4 AND hub_state IS NULL",
    )?;
    let mut posts = posts.query(params![room, reader.harness, reader.session_id, seq])?;
    while let Some(row) = posts.next()? {
        if root_of(row.get(0)?)? == root {
            return Ok(true);
        }
    }
    Ok(false)
}

impl AlfonsoCoreStore {
    /// Find participants whose reply chains meet within the last 256 posts at
    /// or before `seq`. Callers may also know ancestors outside that window.
    pub fn room_meeting_thread_participants(
        &self,
        room: &str,
        seq: i64,
        reply_to: i64,
    ) -> Result<Vec<RoomIdentity>, CoreStoreError> {
        self.with_read(|c| recent_meeting_thread_participants(c, room, seq, reply_to))
    }
}

fn recent_meeting_thread_participants(
    c: &Connection,
    room: &str,
    seq: i64,
    reply_to: i64,
) -> rusqlite::Result<Vec<RoomIdentity>> {
    const HISTORY_LIMIT: usize = 256;
    let mut query = c.prepare_cached("SELECT seq,json_extract(body_json,'$.replyToSeq'),author_harness,author_session_id FROM room_events INDEXED BY sqlite_autoindex_room_events_1 WHERE room_id=?1 AND seq<=?2 AND kind='post' AND hub_state IS NULL ORDER BY seq DESC LIMIT ?3")?;
    let history = query
        .query_map(params![room, seq, HISTORY_LIMIT as i64], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let parents = history
        .iter()
        .map(|event| (event.0, event.1))
        .collect::<HashMap<_, _>>();
    let mut roots = crate::wake_delivery::ThreadRoots::new(&parents);
    let root = roots.root_of(seq, Some(reply_to));
    Ok(history
        .iter()
        .filter(|event| Some(event.0) == root || roots.root_of(event.0, event.1) == root)
        .filter_map(|event| Some(RoomIdentity::new(event.2.as_deref()?, event.3.as_deref()?)))
        .collect())
}
