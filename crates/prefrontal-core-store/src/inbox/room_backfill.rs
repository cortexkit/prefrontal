use super::InboxTarget;
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::rooms::RoomIdentity;
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

const BACKFILL_EVENTS_PER_PASS: i64 = 512;

// Only unfinished memberships reach the pending-fold priority check. After
// backfill completes, the partial index makes this an empty agent lookup.
const PICK_ROOM: &str =
    "SELECT m.room_id FROM room_members m INDEXED BY room_members_inbox_backfill_idx
    WHERE m.agent_id=?1 AND m.agent_id IS NOT NULL
    AND m.inbox_backfill_seq<m.inbox_backfill_through_seq
    AND NOT EXISTS (SELECT 1 FROM rooms r WHERE r.room_id=m.room_id AND r.hub_mode<>'local'
        AND NOT (r.hub_mode='hub' AND m.inbox_backfill_seq<r.hub_history_through_seq
            AND EXISTS (SELECT 1 FROM room_hub_store h WHERE h.box_id=r.hub_origin_box)))
    ORDER BY EXISTS(SELECT 1 FROM inbox_item i WHERE i.target_kind='head' AND i.target_id=?1
        AND i.family='room_post' AND i.state='pending'
        AND json_extract(i.source_json,'$.room_fold.room_id')=m.room_id) DESC,
        m.room_id LIMIT 1";

#[cfg(test)]
#[path = "room_backfill_tests.rs"]
mod tests;

impl AlfonsoCoreStore {
    /// Include ranges whose room history is not available on this computer
    /// yet: restoring that history can resume the backfill without changing
    /// any pending inbox item.
    pub fn inbox_has_unfinished_room_facts(&self, head: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM room_members INDEXED BY room_members_inbox_backfill_idx
                WHERE agent_id=?1 AND agent_id IS NOT NULL
                  AND inbox_backfill_seq<inbox_backfill_through_seq)",
            )?
            .query_row([head], |row| row.get(0))
        })
    }

    /// Run backfill steps for `target` until nothing is left or `budget` is
    /// spent. Each step writes `room_members`, an inbox input, so leaving the
    /// rest to later passes made every step trigger another whole pass.
    pub fn inbox_backfill_room_facts_for_pass(
        &self,
        target: &InboxTarget,
        budget: std::time::Duration,
    ) -> Result<usize, CoreStoreError> {
        let started = std::time::Instant::now();
        let mut total = 0;
        loop {
            let events = self.inbox_backfill_room_facts(target)?;
            total += events;
            if events == 0 || started.elapsed() >= budget {
                return Ok(total);
            }
        }
    }

    /// Recover pre-upgrade recipient facts in bounded scheduler passes. Fanout
    /// no longer retains them after admission. Only room folds wait for this
    /// cursor; questions and other inbox families remain claimable meanwhile.
    pub fn inbox_backfill_room_facts(&self, target: &InboxTarget) -> Result<usize, CoreStoreError> {
        let _timer = super::read_metrics::ReadTimer::new(target, "room_backfill");
        let InboxTarget::Head(agent) = target else {
            return Ok(0);
        };
        let room: Option<String> =
            self.with_read(|c| c.query_row(PICK_ROOM, [agent], |row| row.get(0)).optional())?;
        let Some(room) = room else {
            return Ok(0);
        };
        self.with_inbox_writer("room_fact_backfill", |c| {
            let tx = c.unchecked_transaction()?;
            let (since, through): (i64,i64) = tx.query_row(
                "SELECT max(min(inbox_backfill_seq),min(ack_cursor)),
                    CASE WHEN hub_mode='hub' THEN min(max(inbox_backfill_through_seq),hub_history_through_seq)
                         ELSE max(inbox_backfill_through_seq) END
                 FROM room_members LEFT JOIN rooms USING(room_id) WHERE room_id=?1 AND agent_id=?2",
                params![room,agent], |row| Ok((row.get(0)?,row.get(1)?)),
            )?;
            let meeting: bool = tx.query_row(
                "SELECT mode='meeting' FROM rooms WHERE room_id=?1",
                [&room],
                |row| row.get(0),
            )?;
            let events = {
                let mut query = tx.prepare(
                    "SELECT seq,kind,body_json FROM room_events
                    WHERE room_id=?1 AND seq>?2 AND seq<=?3 ORDER BY seq LIMIT ?4",
                )?;
                let rows = query.query_map(
                    params![room, since, through, BACKFILL_EVENTS_PER_PASS],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let addressed = |harness: &str, session: &str| -> rusqlite::Result<bool> {
                Ok(crate::room_residence_identity::author_agent(
                    &tx,
                    &room,
                    &RoomIdentity::new(harness, session),
                )?
                .as_deref()
                    == Some(agent.as_str()))
            };
            for (seq, kind, body) in &events {
                if kind != "post" {
                    continue;
                }
                let Ok(body) = serde_json::from_str::<Value>(body) else {
                    continue;
                };
                // Meeting @all posts have no resolved mentions array. Backfill
                // keeps their bodies because historical chair roles may be lost.
                let mut mandatory = body["urgent"] == true
                    || (meeting
                        && prefrontal_core::rooms::cadence::contains_all_mention(
                            body["text"].as_str().unwrap_or_default(),
                        ));
                for mention in body["mentions"].as_array().into_iter().flatten() {
                    if let (Some(harness), Some(session)) =
                        (mention["harness"].as_str(), mention["sessionId"].as_str())
                    {
                        mandatory |= addressed(harness, session)?;
                    }
                }
                if let Some(reply) = body["replyToSeq"].as_i64() {
                    mandatory |=
                        crate::room_residence_identity::event_author_agent(&tx, &room, reply)?
                            .as_deref()
                            == Some(agent.as_str());
                }
                if mandatory {
                    tx.execute(
                        "INSERT OR IGNORE INTO inbox_room_mandatory_post(room_id,agent_id,post_seq)
                        VALUES(?1,?2,?3)",
                        params![room, agent, seq],
                    )?;
                }
            }
            let high = if events.len() < BACKFILL_EVENTS_PER_PASS as usize {
                through
            } else {
                events.last().map_or(through, |event| event.0)
            };
            tx.execute(
                "UPDATE room_members SET inbox_backfill_seq=max(inbox_backfill_seq,?3)
                WHERE room_id=?1 AND agent_id=?2",
                params![room, agent, high],
            )?;
            tx.commit()?;
            Ok(events.len())
        })
    }
}
