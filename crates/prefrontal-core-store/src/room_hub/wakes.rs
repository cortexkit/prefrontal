use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};

use crate::{agent_registry::LocalMachineIdSource, AlfonsoCoreStore, CoreStoreError};

const UNRESOLVED_MS: i64 = 10 * 60 * 1000;
const RECIPIENTS_PER_WRITE: usize = 128;

macro_rules! wake_recipient_filter {
    () => {
        " FROM room_hub_recipient p
          WHERE p.status<>'approved' AND p.agent_id>?1 AND p.id<=?3
            AND p.agent_id NOT IN (SELECT value FROM json_each(?4))
            AND NOT EXISTS (SELECT 1 FROM agent a
                            WHERE a.agent_id=p.agent_id AND a.terminal_reason IS NOT NULL)"
    };
}

const RECIPIENT_WAKE_BATCH: &str = concat!(
    "SELECT DISTINCT p.agent_id",
    wake_recipient_filter!(),
    " ORDER BY agent_id LIMIT +?2"
);

const FULL_WAKE_BATCH: &str = concat!(
    "SELECT p.agent_id",
    wake_recipient_filter!(),
    " UNION
      SELECT m.agent_id FROM room_members m JOIN rooms r USING(room_id)
      LEFT JOIN room_hub_residence t ON t.agent_id=m.agent_id
      LEFT JOIN entorhinal_residence e ON e.agent_id=m.agent_id
      WHERE r.hub_mode IN ('hub','seeding') AND m.agent_id>?1
        AND m.agent_id NOT IN (SELECT value FROM json_each(?4))
        AND (t.agent_id IS NULL OR e.epoch>t.generation)
        AND NOT EXISTS (SELECT 1 FROM agent a
                        WHERE a.agent_id=m.agent_id AND a.terminal_reason IS NOT NULL)
      UNION
      SELECT c.agent_id FROM room_hub_told c JOIN rooms r USING(room_id)
      JOIN room_hub_residence t ON t.agent_id=c.agent_id
      JOIN room_hub_store h ON t.holder_box=h.box_id
      WHERE c.catch_up=1 AND r.hub_mode='hub' AND c.agent_id>?1
        AND c.agent_id NOT IN (SELECT value FROM json_each(?4))
      ORDER BY agent_id LIMIT +?2"
);

#[cfg(test)]
pub(crate) const CONCATENATED_WAKE_BATCH_SQL: [&str; 2] = [RECIPIENT_WAKE_BATCH, FULL_WAKE_BATCH];

#[cfg(feature = "test-support")]
thread_local! {
    static WAKE_SCAN_STEPS: std::cell::RefCell<Vec<(bool, i32)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Rooms whose residence incident needs a fresh decision: rooms with a hub
/// recipient whose residence stayed unknown past the cutoff (`?1`), rooms with
/// an unapproved recipient whose agent has ended, and rooms with an active
/// residence incident. It runs after room commits, so both recipient branches
/// read only their partial indexes, which carry `room_id`. Left to choose,
/// SQLite scans every recipient through the unique key to get the union in
/// room order, so both indexes are pinned.
pub(crate) const UNRESOLVED_WAKE_ROOMS_SQL: &str =
    "SELECT p.room_id FROM room_hub_recipient p INDEXED BY room_hub_recipient_unknown
     JOIN rooms r USING(room_id)
     WHERE p.status='unknown' AND p.deferred_at<=?1 AND r.hub_mode='hub'
     UNION SELECT p.room_id FROM room_hub_recipient p INDEXED BY room_hub_recipient_pending
     JOIN agent a USING(agent_id)
     WHERE p.status<>'approved' AND a.terminal_reason IS NOT NULL
     UNION SELECT room_id FROM room_hub_incident WHERE fault='residence' AND active=1";

#[cfg(test)]
#[path = "wakes_tests.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HubWakeResidence {
    Unknown,
    Gone,
    Unclaimed,
    Held { holder_box: String, generation: i64 },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HubWakeScan {
    /// Also discover new memberships and residence claims before a post arrives.
    Full,
    Recipients,
}

type Membership = (String, String, i64);

/// Each agent's hub memberships as they were before a whereabouts lookup.
/// Cursor and delivery progress do not change a membership's identity.
#[derive(Default)]
pub struct HubWakeMemberships(HashMap<String, Vec<Membership>>);
prefrontal_core::held_bytes!(entries(0) HubWakeMemberships { 0 });

impl HubWakeMemberships {
    fn read<'a>(c: &Connection, agents: impl Iterator<Item = &'a str>) -> rusqlite::Result<Self> {
        let agents: Vec<_> = agents.collect();
        let mut memberships = HashMap::<_, Vec<_>>::new();
        if !agents.is_empty() {
            let agents = serde_json::json!(agents).to_string();
            let mut query = c.prepare_cached(
                "SELECT m.agent_id,m.room_id,m.member_key,m.created_at
                 FROM json_each(?1) ids JOIN room_members m ON m.agent_id=ids.value
                 JOIN rooms r USING(room_id) WHERE r.hub_mode IN ('hub','seeding')
                 ORDER BY m.agent_id,m.room_id,m.member_key",
            )?;
            let mut rows = query.query([agents])?;
            while let Some(row) = rows.next()? {
                memberships
                    .entry(row.get::<_, String>(0)?)
                    .or_default()
                    .push((row.get(1)?, row.get(2)?, row.get(3)?));
            }
        }
        Ok(Self(memberships))
    }
}

type Tenure = (String, i64, u64);

fn tenure(tx: &Connection, agent: &str) -> rusqlite::Result<Option<Tenure>> {
    tx.query_row(
        "SELECT holder_box,generation,hold_from_hub_seq FROM room_hub_residence WHERE agent_id=?1",
        [agent],
        |r| Ok((r.get(0)?, r.get(1)?, crate::sql_int::get(r, 2)?)),
    )
    .optional()
}

/// The claim generation under which the head left the computer its cut came
/// from, until this computer first sees a newer claim.
fn takeover(c: &Connection, agent: &str) -> rusqlite::Result<Option<i64>> {
    c.query_row(
        "SELECT left_generation FROM room_hub_takeover WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

impl AlfonsoCoreStore {
    #[cfg(feature = "test-support")]
    pub fn take_hub_wake_scan_steps_for_test(&self) -> Vec<(bool, i32)> {
        WAKE_SCAN_STEPS.with(|steps| std::mem::take(&mut *steps.borrow_mut()))
    }

    pub fn hub_room_wake_memberships(
        &self,
        agents: &[String],
    ) -> Result<HubWakeMemberships, CoreStoreError> {
        self.with_read(|c| HubWakeMemberships::read(c, agents.iter().map(String::as_str)))
    }

    pub fn hub_room_note_wake_deletions<'a>(
        &self,
        before: &HubWakeMemberships,
        returned: impl Iterator<Item = &'a str>,
        deleted: impl Iterator<Item = &'a str>,
    ) {
        let mut cached = self
            .hub_wake_deletions
            .lock()
            .expect("wake deletion cache poisoned");
        for agent in returned {
            cached.0.remove(agent);
        }
        for agent in deleted {
            if let Some(memberships) = before.0.get(agent) {
                cached.0.insert(agent.to_owned(), memberships.clone());
            }
        }
    }

    fn with_confirmed_wake_deletions<T>(
        &self,
        c: &Connection,
        use_ids: impl FnOnce(&str) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let mut cached = self
            .hub_wake_deletions
            .lock()
            .expect("wake deletion cache poisoned");
        if cached.0.is_empty() {
            return use_ids("[]");
        }
        let current = HubWakeMemberships::read(c, cached.0.keys().map(String::as_str))?;
        cached
            .0
            .retain(|agent, before| current.0.get(agent) == Some(before));
        let ids = serde_json::json!(cached.0.keys().collect::<Vec<_>>()).to_string();
        use_ids(&ids)
    }

    pub fn hub_room_wake_start(&self) -> Result<Option<u64>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row("SELECT wake_start_seq FROM room_hub_store", [], |r| {
                crate::sql_int::get_optional(r, 0)
            })
        })
    }

    pub fn hub_room_record_wake_start(&self, head: u64) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE room_hub_store SET wake_start_seq=?1 WHERE wake_start_seq IS NULL",
                [crate::sql_int::bind(head)?],
            )?;
            Ok(())
        })
    }

    /// Select recipients to approve. A full scan also finds tenures that need
    /// a stream position sampled before the next post.
    pub fn hub_room_wake_batch(
        &self,
        scan: HubWakeScan,
        after: &str,
        limit: usize,
    ) -> Result<(Vec<String>, i64), CoreStoreError> {
        self.with_read(|c| {
            let through = c.query_row(
                "SELECT coalesce(max(id),0) FROM room_hub_recipient",
                [],
                |r| r.get(0),
            )?;
            let agents = self.with_confirmed_wake_deletions(c, |deleted| {
                let mut stmt = c.prepare_cached(match scan {
                    HubWakeScan::Full => FULL_WAKE_BATCH,
                    HubWakeScan::Recipients => RECIPIENT_WAKE_BATCH,
                })?;
                #[cfg(feature = "test-support")]
                stmt.reset_status(rusqlite::StatementStatus::VmStep);
                let agents = stmt
                    .query_map(
                        params![after, crate::sql_int::bind(limit)?, through, deleted],
                        |r| r.get(0),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                #[cfg(feature = "test-support")]
                WAKE_SCAN_STEPS.with(|steps| {
                    steps.borrow_mut().push((
                        scan == HubWakeScan::Full,
                        stmt.get_status(rusqlite::StatementStatus::VmStep),
                    ))
                });
                Ok(agents)
            })?;
            Ok((agents, through))
        })
    }

    pub fn hub_room_acquisition_needed(
        &self,
        readings: &[(String, HubWakeResidence)],
    ) -> Result<bool, CoreStoreError> {
        let LocalMachineIdSource::Daemon(local) = self.local_machine_id_source() else {
            return Ok(false);
        };
        self.with_read(|c| {
            for (agent, reading) in readings {
                if let HubWakeResidence::Held {
                    holder_box,
                    generation,
                } = reading
                {
                    if holder_box.eq_ignore_ascii_case(&local)
                        && tenure(c, agent)?.is_some_and(|old| *generation > old.1)
                        && takeover(c, agent)?.is_none_or(|left| *generation <= left)
                    {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })
    }

    /// Consume only fresh readings. When this computer acquires residence, sample
    /// the stream head after reading residence and use it as the wake cutoff.
    pub fn hub_room_resolve_wakes(
        &self,
        readings: &[(String, HubWakeResidence)],
        through: i64,
        stream_head: Option<u64>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let LocalMachineIdSource::Daemon(local) = self.local_machine_id_source() else {
            return Ok(());
        };
        for (agent, reading) in readings {
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                if let Some(start) = tx
                    .query_row(
                        "SELECT wake_start_seq FROM room_hub_store WHERE box_id=?1",
                        [&local],
                        |r| crate::sql_int::get_optional::<u64>(r, 0),
                    )
                    .optional()?
                    .flatten()
                {
                    resolve(
                        &tx,
                        &local,
                        agent,
                        reading,
                        start,
                        through,
                        stream_head,
                        now,
                    )?;
                }
                tx.commit()
            })?;
        }
        self.hub_room_check_unresolved_wakes(now)
    }

    pub fn hub_room_check_unresolved_wakes(&self, now: i64) -> Result<(), CoreStoreError> {
        super::incidents::resolve_inactive(self, now)?;
        // Posts can add deferred rows after a deletion has been confirmed.
        // Discard them without another Entorhinal request.
        let cached_deletion = !self
            .hub_wake_deletions
            .lock()
            .expect("wake deletion cache poisoned")
            .0
            .is_empty();
        if cached_deletion
            && self.with_read(|c| {
                self.with_confirmed_wake_deletions(c, |deleted| {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM room_hub_recipient WHERE status<>'approved'
             AND agent_id IN (SELECT value FROM json_each(?1)))",
                        [deleted],
                        |row| row.get::<_, bool>(0),
                    )
                })
            })?
        {
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                self.with_confirmed_wake_deletions(&tx, |deleted| {
                    tx.execute(
                        "DELETE FROM room_hub_recipient WHERE status<>'approved'
                     AND agent_id IN (SELECT value FROM json_each(?1))",
                        [deleted],
                    )
                })?;
                tx.commit()
            })?;
        }
        let cutoff = now.saturating_sub(UNRESOLVED_MS);
        let rooms: Vec<String> = self.with_read(|c| {
            c.prepare_cached(UNRESOLVED_WAKE_ROOMS_SQL)?
                .query_map([cutoff], |r| r.get(0))?
                .collect()
        })?;
        for room in rooms {
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                // Terminal agents are not sent to Entorhinal, but their old
                // deferred wakes must not keep a residence incident active.
                tx.execute(
                    "DELETE FROM room_hub_recipient AS p WHERE p.room_id=?1 AND p.status<>'approved'
                     AND EXISTS (SELECT 1 FROM agent a WHERE a.agent_id=p.agent_id AND a.terminal_reason IS NOT NULL)",
                    [&room],
                )?;
                let unresolved: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM room_hub_recipient p JOIN rooms r USING(room_id)
                     WHERE p.room_id=?1 AND p.status='unknown' AND p.deferred_at<=?2 AND r.hub_mode='hub')",
                    params![room, cutoff], |r| r.get(0),
                )?;
                if unresolved {
                    super::incidents::raise_incident(&tx, &room, "residence", now)?;
                } else {
                    super::incidents::clear_incident(&tx, &room, "residence", now)?;
                }
                tx.commit()
            })?;
        }
        Ok(())
    }
}

fn resolve(
    tx: &Connection,
    local: &str,
    agent: &str,
    reading: &HubWakeResidence,
    start: u64,
    through: i64,
    stream_head: Option<u64>,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM room_hub_recipient AS p WHERE agent_id=?1 AND status<>'approved'
         AND ((?2 AND p.id<=?3)
              OR EXISTS (SELECT 1 FROM agent a WHERE a.agent_id=p.agent_id AND a.terminal_reason IS NOT NULL)
              OR NOT EXISTS (SELECT 1 FROM room_members m JOIN rooms r USING(room_id)
                  WHERE m.room_id=p.room_id AND m.agent_id=p.agent_id AND r.hub_mode='hub'))",
        params![agent, matches!(reading, HubWakeResidence::Gone), through],
    )?;
    if matches!(reading, HubWakeResidence::Gone) {
        return Ok(());
    }
    let old = tenure(tx, agent)?;
    let change = match reading {
        HubWakeResidence::Held {
            holder_box,
            generation,
        } if *generation > 0
            && !holder_box.is_empty()
            && old.as_ref().is_none_or(|(holder, epoch, _)| {
                *generation > *epoch
                    || (*generation == *epoch && holder_box.eq_ignore_ascii_case(holder))
            }) =>
        {
            Some((holder_box.to_ascii_lowercase(), *generation))
        }
        _ => None,
    };
    let Some((holder, generation)) = change else {
        let status = if matches!(reading, HubWakeResidence::Unclaimed) {
            "unclaimed"
        } else {
            "unknown"
        };
        return set_deferred_status(tx, agent, through, status);
    };
    let here = holder.eq_ignore_ascii_case(local);
    if here
        && old.as_ref().is_none_or(|old| generation > old.1)
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase='staged')",
            [agent],
            |r| r.get(0),
        )?
    {
        // The cut that says what the head has been told is not installed yet.
        return set_deferred_status(tx, agent, through, "unknown");
    }
    let left = takeover(tx, agent)?;
    let arrives = here && left.is_some_and(|left| generation > left);
    let acquisition = here && !arrives && old.as_ref().is_some_and(|old| generation > old.1);
    if arrives {
        begin_after_move(tx, agent, now)?;
    } else if (acquisition || !here) && left.is_none_or(|left| generation > left) {
        // Another computer has told the head more since these numbers were taken.
        tx.execute("DELETE FROM room_hub_told WHERE agent_id=?1", [agent])?;
        tx.execute("DELETE FROM room_hub_takeover WHERE agent_id=?1", [agent])?;
    }
    let floor = if acquisition {
        let Some(floor) = stream_head else {
            return set_deferred_status(tx, agent, through, "unknown");
        };
        floor
    } else if arrives {
        // `room_hub_told` decides per room instead.
        0
    } else {
        old.as_ref().map_or(start, |old| old.2)
    };
    tx.execute(
        "INSERT INTO room_hub_residence(agent_id,holder_box,generation,hold_from_hub_seq) VALUES (?1,?2,?3,?4)
         ON CONFLICT(agent_id) DO UPDATE SET holder_box=excluded.holder_box,generation=excluded.generation,
             hold_from_hub_seq=excluded.hold_from_hub_seq WHERE excluded.generation>generation",
        params![agent, holder, generation, crate::sql_int::bind(floor)?],
    )?;
    if acquisition {
        reset_cursors(tx, agent, floor)?;
    }
    if acquisition || (!here && old.is_some_and(|old| old.0.eq_ignore_ascii_case(local))) {
        discard_live_fanout(tx, agent, now)?;
    }
    if !here {
        tx.execute(
            "DELETE FROM room_hub_recipient WHERE agent_id=?1 AND status<>'approved' AND id<=?2",
            params![agent, through],
        )?;
        return Ok(());
    }
    tx.execute(
        "DELETE FROM room_hub_recipient WHERE agent_id=?1 AND status<>'approved' AND hub_seq<=?2",
        params![agent, crate::sql_int::bind(floor)?],
    )?;
    if acquisition {
        return Ok(());
    }
    crate::rooms::hub_apply::moved_head::catch_up(tx, agent, now)?;
    let live_here: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        [agent],
        |r| r.get(0),
    )?;
    if !live_here {
        return set_deferred_status(tx, agent, through, "waiting_registry");
    }
    approve(tx, agent, through)
}

/// Start a stay whose cut says how far the head has got in each shared room.
/// What an earlier stay left behind here is no longer true.
fn begin_after_move(tx: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM room_hub_residence WHERE agent_id=?1", [agent])?;
    tx.execute("DELETE FROM room_hub_takeover WHERE agent_id=?1", [agent])?;
    tx.execute("DELETE FROM room_hub_recipient WHERE agent_id=?1", [agent])?;
    discard_live_fanout(tx, agent, now)?;
    tx.execute(
        "UPDATE room_members SET inbox_claimed_attempt_id=NULL,inbox_claimed_through_seq=0
         WHERE agent_id=?1 AND inbox_claimed_attempt_id IS NOT NULL",
        [agent],
    )?;
    // The head may have joined a room after the cut. Its seat here then starts
    // at the invitation, which is where it must go on.
    tx.execute(
        "INSERT INTO room_hub_told(agent_id,room_id,hub_seq,catch_up)
         SELECT DISTINCT ?1,m.room_id,0,1 FROM room_members m JOIN rooms r USING(room_id)
         WHERE m.agent_id=?1 AND r.hub_mode<>'local'
         ON CONFLICT(agent_id,room_id) DO NOTHING",
        [agent],
    )?;
    Ok(())
}

fn set_deferred_status(
    tx: &Connection,
    agent: &str,
    through: i64,
    status: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_recipient SET status=?2 WHERE agent_id=?1 AND status<>'approved' AND status<>?2 AND id<=?3",
        params![agent, status, through],
    )?;
    Ok(())
}

fn approve(tx: &Connection, agent: &str, through: i64) -> rusqlite::Result<()> {
    let candidates = tx
        .prepare_cached(
            "SELECT room_id,seq FROM room_hub_recipient WHERE agent_id=+?1 AND status<>'approved' AND id<=?2
         ORDER BY hub_seq LIMIT +?3",
        )?
        .query_map(params![agent, through, crate::sql_int::bind(RECIPIENTS_PER_WRITE)?], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (room, seq) in candidates {
        let inserted = tx.execute(
            "INSERT INTO room_post_fanout(room_id,seq,agent_id,posted_at,wake,break_through,urgent,urgent_user_mention)
             SELECT p.room_id,p.seq,p.agent_id,p.posted_at,p.wake,0,p.urgent,p.urgent_user_mention
             FROM room_hub_recipient p JOIN room_members m USING(room_id,agent_id)
             WHERE p.room_id=?1 AND p.seq=?2 AND p.agent_id=?3 AND p.seq>max(m.ack_cursor,m.inbox_delivered_seq)",
            params![room, seq, agent],
        )?;
        if inserted == 1 {
            tx.execute("UPDATE room_hub_recipient SET status='approved' WHERE room_id=?1 AND seq=?2 AND agent_id=?3", params![room, seq, agent])?;
        } else {
            tx.execute(
                "DELETE FROM room_hub_recipient WHERE room_id=?1 AND seq=?2 AND agent_id=?3",
                params![room, seq, agent],
            )?;
        }
    }
    Ok(())
}

pub(crate) const ADVANCE: &str =
    "ack_cursor=max(ack_cursor,n),signal_watermark=max(signal_watermark,n),
    served_seq=max(served_seq,n),folded_through_seq=max(coalesce(folded_through_seq,0),n),
    inbox_delivered_seq=max(inbox_delivered_seq,n),inbox_backfill_seq=max(inbox_backfill_seq,n),
    inbox_backfill_through_seq=max(inbox_backfill_through_seq,n)";

fn reset_cursors(tx: &Connection, agent: &str, floor: u64) -> rusqlite::Result<()> {
    tx.prepare_cached(&format!(
        "WITH head AS MATERIALIZED (
           SELECT m.room_id,coalesce((SELECT max(e.seq) FROM room_events e
               WHERE e.room_id=m.room_id AND coalesce(e.hub_seq,0)<=?2),0) AS n
           FROM room_members m JOIN rooms r USING(room_id) WHERE m.agent_id=?1 AND r.hub_mode='hub'
         ) UPDATE room_members AS m SET {ADVANCE},fold_opened_at=NULL,fold_flush_at=NULL,
            digest_low_seq=NULL,digest_high_seq=NULL,digest_folded_seqs=NULL,digest_addressed_count=NULL
         FROM head WHERE m.room_id=head.room_id AND m.agent_id=?1",
    ))?.execute(params![agent, crate::sql_int::bind(floor)?])?;
    Ok(())
}

fn discard_live_fanout(tx: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM room_post_fanout AS p WHERE agent_id=?1 AND EXISTS (SELECT 1 FROM rooms r
           WHERE r.room_id=p.room_id AND r.hub_mode='hub' AND p.seq>r.hub_history_through_seq)",
        [agent],
    )?;
    tx.execute(
        "UPDATE inbox_item AS i SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
         WHERE target_kind='head' AND target_id=?1 AND family='room_post' AND state='pending'
           AND EXISTS (SELECT 1 FROM rooms r WHERE r.room_id=json_extract(i.source_json,'$.room_fold.room_id')
             AND r.hub_mode='hub' AND json_extract(i.source_json,'$.room_fold.generation')>r.hub_history_through_seq)",
        params![agent, now],
    )?;
    Ok(())
}

pub(crate) fn advance_below_floor(
    tx: &Connection,
    room: &str,
    n: i64,
    hub_seq: u64,
) -> rusqlite::Result<()> {
    tx.prepare_cached(&format!(
        "WITH head(n) AS (VALUES (?2)) UPDATE room_members AS m SET {ADVANCE}
          FROM head WHERE m.room_id=?1 AND (EXISTS (
            SELECT 1 FROM room_hub_residence t JOIN room_hub_store h ON t.holder_box=h.box_id
            WHERE t.agent_id=m.agent_id AND t.hold_from_hub_seq>=?3
          ) OR EXISTS (
            SELECT 1 FROM room_hub_told c
            WHERE c.agent_id=m.agent_id AND c.room_id=m.room_id AND c.hub_seq>=?3
          ))",
    ))?
    .execute(params![room, n, crate::sql_int::bind(hub_seq)?])?;
    Ok(())
}

pub(crate) struct PostRecipient<'a> {
    pub room: &'a str,
    pub seq: i64,
    pub agent: &'a str,
    pub posted_at: i64,
    pub wake: bool,
    pub urgent: bool,
    pub user_mention: bool,
}

pub(crate) fn defer(
    tx: &Connection,
    target: PostRecipient<'_>,
    hub_seq: u64,
    received_at: i64,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO room_hub_recipient(room_id,seq,agent_id,hub_seq,posted_at,deferred_at,
           wake,break_through,urgent,urgent_user_mention,status)
         SELECT ?1,?2,?3,?4,?5,?6,?7,0,?8,?9,'unknown' WHERE NOT EXISTS (
           SELECT 1 FROM room_hub_residence t JOIN room_hub_store h ON t.holder_box=h.box_id
           WHERE t.agent_id=?3 AND t.hold_from_hub_seq>=?4
         ) AND NOT EXISTS (
           SELECT 1 FROM room_hub_told c WHERE c.agent_id=?3 AND c.room_id=?1 AND c.hub_seq>=?4
         ) ON CONFLICT(room_id,seq,agent_id) DO NOTHING",
    )?
    .execute(params![
        target.room,
        target.seq,
        target.agent,
        crate::sql_int::bind(hub_seq)?,
        target.posted_at,
        received_at,
        target.wake,
        target.urgent,
        target.user_mention
    ])?;
    Ok(())
}
