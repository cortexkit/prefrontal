//! Resolve board proposals from committed room posts, off the post write path.
use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::rooms::{RoomEventRecord, RoomKind, RoomRsvp, RoomSnapshot};
use rusqlite::{params, Connection};
use serde_json::json;

use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod matching;
use matching::{Match, PostBuilds};

pub const FAMILY: &str = "room_board_proposal";

// Seat membership is captured with the post. No board is read on this path.
pub(crate) fn queue(
    c: &Connection,
    snapshot: &RoomSnapshot,
    departed: &BTreeSet<String>,
    event: &RoomEventRecord,
) -> rusqlite::Result<()> {
    if snapshot.room.mode == RoomKind::Board {
        return Ok(());
    }
    let recipients = snapshot
        .members
        .iter()
        .filter(|m| !m.identity.is_pending_seat() && m.rsvp != RoomRsvp::Declined)
        .filter_map(|m| m.agent_id.as_deref())
        .filter(|id| !departed.contains(*id))
        .collect::<BTreeSet<_>>();
    if !recipients.is_empty() {
        c.execute(
            "INSERT OR IGNORE INTO room_board_post_pending(room_id,post_seq,recipients)
             VALUES (?1,?2,?3)",
            params![event.room_id, event.seq, json!(recipients).to_string()],
        )?;
    }
    Ok(())
}

pub struct RoomBoardPost {
    room: String,
    seq: i64,
    text: String,
    has_hash: bool,
    author_agent: Option<String>,
    recipients: Vec<String>,
}

impl RoomBoardPost {
    pub fn needs_module_catalog(&self) -> bool {
        self.has_hash
    }
}

struct Item {
    id: String,
    lane: String,
    text: String,
    follow_up: Option<String>,
}

// Walk only this owner's live lanes and seek directly into each lane's items.
const OPEN_ITEMS: &str = "SELECT i.id,l.title,i.text,i.follow_up
    FROM board_lane l INDEXED BY board_live_lane_position
    CROSS JOIN board_item i INDEXED BY board_item_lane_position
    WHERE l.agent=?1 AND l.retired_at IS NULL AND i.agent=l.agent AND i.lane_id=l.id
      AND i.retired_at IS NULL AND i.state<>'done'
    ORDER BY l.position,l.id,i.position,i.id";

fn eligible(c: &Connection, room: &str, agent: &str) -> rusqlite::Result<bool> {
    // A hub post is applied on every replica. Only the local holder can read
    // this board and file its notice, and a removed seat no longer qualifies.
    Ok(!crate::entorhinal_residence::not_held_here(c, agent)?
        && c.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM room_members m JOIN agent a USING(agent_id)
             WHERE m.room_id=?1 AND m.agent_id=?2 AND m.rsvp<>'declined'
               AND a.terminal_reason IS NULL)",
        )?
        .query_row(params![room, agent], |r| r.get::<_, bool>(0))?)
}

fn open_items(c: &Connection, agent: &str) -> rusqlite::Result<Vec<Item>> {
    c.prepare_cached(OPEN_ITEMS)?
        .query_map([agent], |r| {
            Ok(Item {
                id: r.get(0)?,
                lane: r.get(1)?,
                text: r.get(2)?,
                follow_up: r.get(3)?,
            })
        })?
        .collect()
}

impl AlfonsoCoreStore {
    pub fn pending_room_board_posts(
        &self,
        limit: usize,
    ) -> Result<Vec<RoomBoardPost>, CoreStoreError> {
        let rows = self.with_read(|c| {
            let author = crate::room_residence_identity::event_author_agent_sql("e");
            let mut query = c.prepare_cached(&format!(
                "SELECT p.room_id,p.post_seq,p.recipients,json_extract(e.body_json,'$.text'),{author}
                 FROM room_board_post_pending p
                 CROSS JOIN room_events e ON e.room_id=p.room_id AND e.seq=p.post_seq
                 ORDER BY p.room_id,p.post_seq LIMIT ?1",
            ))?;
            let rows = query.query_map([limit as i64], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get(4)?,
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        rows.into_iter()
            .map(|(room, seq, recipients, text, author_agent)| {
                let recipients = serde_json::from_str(&recipients).map_err(|error| {
                    CoreStoreError::new(format!("decode room board proposal recipients: {error}"))
                })?;
                Ok(RoomBoardPost {
                    room,
                    seq,
                    has_hash: matching::has_hash(&text),
                    text,
                    author_agent,
                    recipients,
                })
            })
            .collect()
    }

    pub fn propose_room_board_updates(
        &self,
        post: &RoomBoardPost,
        module_ids: &[&str],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let proposals = post.proposals(module_ids, |agent| {
            self.with_read(|c| {
                if eligible(c, &post.room, agent)? {
                    open_items(c, agent)
                } else {
                    Ok(Vec::new())
                }
            })
        })?;
        self.with_conn_mut(|c| {
            let tx = c.transaction()?;
            let removed = tx.execute(
                "DELETE FROM room_board_post_pending WHERE room_id=?1 AND post_seq=?2",
                params![post.room, post.seq],
            )?;
            if removed != 0 {
                for (agent, matches) in proposals {
                    if eligible(&tx, &post.room, agent)? {
                        post.file_notice(&tx, agent, matches, now)?;
                    }
                }
            }
            tx.commit()
        })
    }
}

impl RoomBoardPost {
    fn proposals<E>(
        &self,
        module_ids: &[&str],
        mut lookup: impl FnMut(&str) -> Result<Vec<Item>, E>,
    ) -> Result<BTreeMap<&str, Vec<(String, String)>>, E> {
        let mut proposals = BTreeMap::new();
        if !self.has_hash {
            return Ok(proposals);
        }
        let builds = PostBuilds::new(&self.text, module_ids);
        if builds.is_empty() {
            return Ok(proposals);
        }
        for agent in &self.recipients {
            let allow_same = self.author_agent.as_deref() != Some(agent.as_str());
            let mut matches = Vec::new();
            for item in lookup(agent)? {
                if let Some(reason) = builds.compare(&item, allow_same) {
                    let line = self.proposal_line(&item, reason);
                    matches.push((item.id, line));
                }
            }
            if !matches.is_empty() {
                proposals.insert(agent.as_str(), matches);
            }
        }
        Ok(proposals)
    }

    fn proposal_line(&self, item: &Item, reason: Match<'_>) -> String {
        let location = format!("post #{} in {}", self.seq, quoted(&self.room));
        let item = format!(
            "item {} ({}, lane {})",
            quoted(&item.id),
            quoted(&item.text),
            quoted(&item.lane)
        );
        match reason {
            Match::Same { id } => format!(
                "Board: {location} names `{id}`, as your {item} does. If that post means the item is finished, mark it done."
            ),
            Match::Newer { module, id, old } => format!(
                "Board: {location} names a newer build `{id}` of {} than your {item} (`{old}`). Mark the item done if the newer build replaces it, or point it at the newer build.",
                quoted(module)
            ),
        }
    }

    fn file_notice(
        &self,
        tx: &rusqlite::Transaction<'_>,
        agent: &str,
        matches: Vec<(String, String)>,
        now: i64,
    ) -> rusqlite::Result<()> {
        // A replay must not add another edition of the holder's post notice,
        // even after the inbox has aged out its own idempotency receipt.
        let already_proposed = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_board_proposal
             WHERE room_id=?1 AND post_seq=?2 AND agent_id=?3)",
            params![self.room, self.seq, agent],
            |r| r.get::<_, bool>(0),
        )?;
        if already_proposed {
            return Ok(());
        }
        let text = matches
            .iter()
            .map(|(_, line)| line.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let notice = CoreNotice {
            family: FAMILY,
            idempotency_key: format!("{FAMILY}:{}:{}:{agent}", self.room, self.seq),
            read_more: format!("room {} post #{} and your board", self.room, self.seq),
            source: json!({
                "room_id": self.room,
                "post_seq": self.seq,
                "full_text": text,
                "currentness": {"kind": "room_fold", "room_id": self.room, "agent_id": agent},
            }),
            text,
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: Attention::Ride,
        };
        if let CoreNoticeOutcome::Inserted { .. } =
            insert_core_notice_tx(tx, &InboxTarget::Head(agent.to_owned()), &notice, now)?
        {
            let mut record = tx.prepare_cached(
                "INSERT INTO room_board_proposal(room_id,post_seq,agent_id,item_id)
                 VALUES (?1,?2,?3,?4)",
            )?;
            for (id, _) in matches {
                record.execute(params![self.room, self.seq, agent, id])?;
            }
        }
        Ok(())
    }
}

fn quoted(value: &str) -> String {
    json!(value)
        .to_string()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
}

#[cfg(test)]
#[path = "room_board_proposals/tests.rs"]
mod tests;
