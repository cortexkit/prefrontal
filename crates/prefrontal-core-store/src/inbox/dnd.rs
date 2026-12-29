//! Do-not-disturb layers and episodes for head targets.
//!
//! The layers are the user's fleet-wide layer (one global row, stored with an
//! empty `agent_id`), the user's per-agent layer, the agent's own layer and an
//! operator-only per-head move hold, also used for user-set Sleep. A move hold
//! admits no exemptions and is the only layer whose `until_ms` may be omitted.
//! Setting a layer again
//! replaces its deadline. A head is in effective DND while any layer that
//! applies to it is stored. Worker targets are never held by DND.
//!
//! A layer stays active from its set commit until a clear commit or its expiry
//! write commits. Expiry writes are committed in `until_ms` order (see
//! `claim::expire_dnd`, which claims and startup recovery also run first), so
//! an episode that ends by expiry ends at the `until_ms` of the layer that left
//! the head with no active layer, however late the write commits.
//!
//! Every episode is persisted per head as an `inbox_dnd_interval` row. The row
//! opens at the commit that makes effective DND active for the head (for a head
//! registered under an already active fleet layer, the next DND commit) and
//! closes at the clear's commit time or at the expiry's `until_ms`. Producer
//! clocks that must not advance while a head is held (ask auto-cancel age,
//! reminder counts) can use [`effective_age_tx`] to subtract their overlap with
//! these intervals.

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::{attempt, claim};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod claims;
pub(crate) use claims::move_hold_claims;
pub use claims::{MoveHoldClaim, MoveHoldOwner};

/// The longest an agent may hold its own layer: `until_ms ≤ now + 1 h`.
pub const AGENT_DND_MAX_MS: i64 = 60 * 60 * 1000;

/// The hold governing delivery to a head. The person's layers take priority
/// over the head's own layer, and a move hold lets nothing through.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DndHold {
    #[default]
    None,
    AgentSelf,
    Person {
        started_at_ms: i64,
    },
    Move,
}

impl DndHold {
    pub fn is_active(self) -> bool {
        self != Self::None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "layer", content = "agent_id", rename_all = "snake_case")]
pub enum DndLayerKey {
    /// The user's fleet-wide layer. It applies to every head.
    UserFleet,
    /// The user's layer for one head.
    UserAgent(String),
    /// The head's own layer; its `until_ms` is capped at one hour after the set.
    AgentSelf(String),
    /// The operator's migration hold for one head; no item passes this layer.
    MoveHold(String),
}

impl DndLayerKey {
    fn parts(&self) -> (&'static str, &str) {
        match self {
            Self::UserFleet => ("user_fleet", ""),
            Self::UserAgent(id) => ("user_agent", id),
            Self::AgentSelf(id) => ("agent_self", id),
            Self::MoveHold(id) => ("move_hold", id),
        }
    }

    fn from_parts(layer: &str, agent_id: String) -> rusqlite::Result<Self> {
        match layer {
            "user_fleet" => Ok(Self::UserFleet),
            "user_agent" => Ok(Self::UserAgent(agent_id)),
            "agent_self" => Ok(Self::AgentSelf(agent_id)),
            "move_hold" => Ok(Self::MoveHold(agent_id)),
            other => Err(rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                format!("unknown DND layer {other}").into(),
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DndLayer {
    pub key: DndLayerKey,
    pub until_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_by: Vec<MoveHoldClaim>,
}

/// One persisted DND episode of one head. `ended_at_ms` is `None` while the
/// episode is still open.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DndInterval {
    pub episode_id: i64,
    pub agent_id: String,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum DndRefusal {
    /// Agent-self, restart holds, and user DND from non-person routes need a deadline.
    MissingDeadline,
    /// A supplied `until_ms` must lie after the set's commit time.
    UntilNotInFuture,
    /// An agent's own layer may end at most [`AGENT_DND_MAX_MS`] after now.
    AgentLayerTooLong { max_until_ms: i64 },
    /// Per-agent layers apply only to a live head.
    UnknownHead,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DndSetReply {
    /// The layer's previous `until_ms` when the set replaced an active layer.
    pub replaced_until_ms: Option<i64>,
    /// Heads whose episode started at this commit.
    pub started: Vec<String>,
    /// Release records this set cancelled.
    pub cancelled_releases: Vec<String>,
    pub held_by: Vec<MoveHoldClaim>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DndChange {
    /// Whether the clear removed the named layer or any claim it can clear.
    /// Overdue expiry writes commit first, so expired layers and claims do not
    /// count as cleared. Always false for an expiry pass.
    pub cleared: bool,
    /// Episodes this commit closed, with their end times.
    pub ended: Vec<DndInterval>,
    /// Heads whose episode started at this commit.
    pub started: Vec<String>,
    pub held_by: Vec<MoveHoldClaim>,
}

/// What `inbox_person_wrote` changed for one Fonso. `woke` says this call ended
/// the person's Sleep claim; `held` says a `move` or `restart` claim still holds
/// the Fonso after the call.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PersonWroteReply {
    pub woke: bool,
    pub held: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DndRestore {
    ChangedSince,
    Restored,
    Cleared,
}

fn row_to_layer(r: &rusqlite::Row<'_>) -> rusqlite::Result<DndLayer> {
    Ok(DndLayer {
        key: DndLayerKey::from_parts(&r.get::<_, String>(0)?, r.get(1)?)?,
        until_ms: r.get(2)?,
        created_at_ms: r.get(3)?,
        updated_at_ms: r.get(4)?,
        held_by: Vec::new(),
    })
}

fn row_to_interval(r: &rusqlite::Row<'_>) -> rusqlite::Result<DndInterval> {
    Ok(DndInterval {
        episode_id: r.get(0)?,
        agent_id: r.get(1)?,
        started_at_ms: r.get(2)?,
        ended_at_ms: r.get(3)?,
    })
}

fn live_head(c: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    c.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {} AND terminal_reason IS NULL)",
            super::HEAD_ROLE_SQL
        ),
        [agent_id],
        |r| r.get(0),
    )
}

pub(crate) fn move_hold_started_at(
    c: &Connection,
    target: &super::InboxTarget,
) -> rusqlite::Result<Option<i64>> {
    let super::InboxTarget::Head(id) = target else {
        return Ok(None);
    };
    c.prepare_cached(
        "SELECT created_at_ms FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1",
    )?
    .query_row([id], |r| r.get(0))
    .optional()
}

/// Whether an ordinary do-not-disturb (the person's fleet or per-head layer,
/// or the head's own) pauses the expiry of an item of `family`, as a move hold
/// pauses every item's. Only a peer message's is paused: its 48-hour clock
/// counts the time its recipient could have taken it, and the inbox tells a
/// recipient that a held item can be read once the hold ends.
pub(crate) fn dnd_pauses_expiry(family: &str, dnd_exempt: bool) -> bool {
    family == super::adopt_c::PEER_MESSAGE && !dnd_exempt
}

/// Start of the head's open do-not-disturb episode, if it has one.
fn open_episode_started_at(c: &Connection, head: &str) -> rusqlite::Result<Option<i64>> {
    c.prepare_cached(
        "SELECT started_at_ms FROM inbox_dnd_interval WHERE agent_id=?1 AND ended_at_ms IS NULL",
    )?
    .query_row([head], |r| r.get(0))
    .optional()
}

/// Since when the hold that now covers `target` has paused the expiry of an
/// item whose expiry an ordinary do-not-disturb pauses when
/// `paused_by_dnd` (see [`dnd_pauses_expiry`]): the move hold's start, or the
/// open episode's start when that is earlier. `None` when nothing pauses it.
pub(crate) fn expiry_paused_since(
    c: &Connection,
    target: &super::InboxTarget,
    paused_by_dnd: bool,
) -> rusqlite::Result<Option<i64>> {
    let move_hold = move_hold_started_at(c, target)?;
    let super::InboxTarget::Head(head) = target else {
        return Ok(move_hold);
    };
    if !paused_by_dnd {
        return Ok(move_hold);
    }
    let episode = open_episode_started_at(c, head)?;
    Ok(match (move_hold, episode) {
        (Some(hold), Some(episode)) => Some(hold.min(episode)),
        (hold, episode) => hold.or(episode),
    })
}

impl AlfonsoCoreStore {
    /// Only a peer past its stored deadline needs a read to decide whether
    /// enough available time has elapsed. The claim checks again on the writer.
    pub fn inbox_expired_for_selection(
        &self,
        item: &super::InboxItem,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if item
            .notice
            .expires_at_ms
            .is_none_or(|at| i128::from(at) > i128::from(now))
        {
            return Ok(false);
        }
        if item.family != super::adopt_c::PEER_MESSAGE {
            return Ok(true);
        }
        self.with_read(|c| expiry_passed(c, item, now, Some(&self.head_availability)))
    }
}

/// Whether `item`'s expiry has passed at `now`, counting only the time no hold
/// paused it. While a hold pauses the item, it is expired only if its expiry
/// passed before the hold began (or before it arrived, if later).
pub(crate) fn expiry_passed(
    c: &Connection,
    item: &super::InboxItem,
    now: i64,
    availability: Option<&crate::head_availability::Availability>,
) -> rusqlite::Result<bool> {
    let Some(at) = item
        .notice
        .expires_at_ms
        .filter(|at| i128::from(*at) <= i128::from(now))
    else {
        return Ok(false);
    };
    let paused = expiry_paused_since(
        c,
        &item.target,
        dnd_pauses_expiry(&item.family, item.dnd_exempt),
    )?;
    if let Some(availability) = availability.filter(|_| item.family == super::adopt_c::PEER_MESSAGE)
    {
        let head = match &item.target {
            super::InboxTarget::Head(id) => Some(id.as_str()),
            _ => None,
        };
        let until = paused.map_or(now, |start| start.max(item.created_at_ms).min(now));
        return availability.peer_expired(
            c,
            head,
            item.created_at_ms,
            at as i64,
            until,
            now,
            dnd_pauses_expiry(&item.family, item.dnd_exempt),
        );
    }
    Ok(paused.is_none_or(|start| i128::from(at) <= i128::from(start.max(item.created_at_ms))))
}

/// Which of a head's undelivered items a resume gives their paused time back.
#[derive(Clone, Copy)]
enum Resumed {
    Every,
    /// Only the items an ordinary do-not-disturb pauses.
    DndPaused,
    /// Every item except those.
    NotDndPaused,
}

/// Resume each clock with its remaining time at `start` or at arrival,
/// whichever was later, by adding the paused time up to `end`. Items that had
/// already expired by then never get more time.
fn resume_items(
    tx: &Transaction<'_>,
    head: &str,
    start: i64,
    end: i64,
    which: Resumed,
) -> rusqlite::Result<()> {
    let filter = match which {
        Resumed::Every => "",
        Resumed::DndPaused => "AND family='peer_message' AND dnd_exempt=0",
        Resumed::NotDndPaused => "AND NOT (family='peer_message' AND dnd_exempt=0)",
    };
    tx.execute(
        &format!(
            "UPDATE inbox_item SET
                 expires_at_ms=min(9223372036854775807,expires_at_ms+(?3-max(?2,created_at_ms))),
                 notice_json=json_set(notice_json,'$.expires_at_ms',
                     min(9223372036854775807,expires_at_ms+(?3-max(?2,created_at_ms))))
             WHERE target_kind='head' AND target_id=?1 AND state IN ('pending','in_flight','unconfirmed')
                AND max(?2,created_at_ms)<?3 AND expires_at_ms>max(?2,created_at_ms) {filter}"
        ),
        params![head, start, end],
    )?;
    Ok(())
}

/// The registry can bounce a peer delivery independently of its inbox item, so
/// its queued deliveries get the same time back.
fn resume_deliveries(
    tx: &Transaction<'_>,
    head: &str,
    start: i64,
    end: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE agent_delivery SET
             expires_at_ms=min(9223372036854775807,expires_at_ms+(?3-max(?2,queued_at_ms)))
         WHERE agent_id=?1 AND state='accepted_queued' AND bounced_at_ms IS NULL
           AND max(?2,queued_at_ms)<?3 AND expires_at_ms>max(?2,queued_at_ms)",
        params![head, start, end],
    )?;
    Ok(())
}

/// A move hold that began at `start` ended at `end`.
pub(super) fn resume_inbox_expiry(
    tx: &Transaction<'_>,
    head: &str,
    start: i64,
    end: i64,
) -> rusqlite::Result<()> {
    // A long sleep must not silently drop what was waiting for the agent.
    let Some(episode) = open_episode_started_at(tx, head)? else {
        resume_items(tx, head, start, end, Resumed::Every)?;
        return resume_deliveries(tx, head, start, end);
    };
    resume_items(tx, head, start, end, Resumed::NotDndPaused)?;
    // The open episode keeps pausing peer messages and registry deliveries,
    // and gives them back its whole length from its own start when it ends.
    // Give them only the part of this hold before the episode began, so no
    // time is counted twice.
    let before_episode = end.min(episode);
    resume_items(tx, head, start, before_episode, Resumed::DndPaused)?;
    resume_deliveries(tx, head, start, before_episode)
}

/// The do-not-disturb episode that began at `start` ended at `end`: give peer
/// messages and registry deliveries back the time it held them.
pub(super) fn resume_dnd_paused_expiry(
    tx: &Transaction<'_>,
    head: &str,
    start: i64,
    end: i64,
) -> rusqlite::Result<()> {
    resume_items(tx, head, start, end, Resumed::DndPaused)?;
    resume_deliveries(tx, head, start, end)
}

pub(super) fn refresh_move_hold(
    tx: &Transaction<'_>,
    agent: &str,
    held_by: &[MoveHoldClaim],
    end_if_empty: i64,
    now: i64,
) -> rusqlite::Result<usize> {
    let deadline = if held_by.is_empty() {
        Some(end_if_empty)
    } else {
        claims::deadline(held_by)
    };
    tx.execute(
        "UPDATE inbox_dnd_layer SET until_ms=?2,updated_at_ms=?3
         WHERE layer='move_hold' AND agent_id=?1",
        params![agent, deadline, now],
    )
}

fn layers_with_claims(
    c: &Connection,
    mut layers: Vec<DndLayer>,
) -> rusqlite::Result<Vec<DndLayer>> {
    for layer in &mut layers {
        if let DndLayerKey::MoveHold(agent) = &layer.key {
            layer.held_by = move_hold_claims(c, agent)?;
        }
    }
    Ok(layers)
}

pub(crate) fn install_imported_move_hold(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let held_by = move_hold_claims(tx, agent)?;
    tx.execute(
        "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
         SELECT 'move_hold',?1,?2,min(created_at_ms),?3 FROM inbox_move_hold_claim WHERE agent_id=?1
         ON CONFLICT(layer,agent_id) DO UPDATE SET until_ms=excluded.until_ms,
            created_at_ms=min(inbox_dnd_layer.created_at_ms,excluded.created_at_ms),updated_at_ms=excluded.updated_at_ms",
        params![agent, claims::deadline(&held_by), now],
    )?;
    Ok(())
}

pub(crate) fn establish_agent_move_hold(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // The source freeze already fences in-flight work. Don't start a new Do not
    // disturb period here: an aborted move must return the old backlog to its
    // normal delivery path.
    claims::set(tx, agent, MoveHoldOwner::Move, None, now)?;
    install_imported_move_hold(tx, agent, now)
}

/// A restore has already retired the backlog and abandoned its attempts. Keep
/// any Sleep the person set via the app, but drop the restart and move holds
/// and the do-not-disturb settings the agents set for themselves. Replacement
/// holds are rebuilt only if the stored Connected Devices verdict says this
/// computer was replaced.
pub(crate) fn restored_sleep<'a>(
    tx: &Transaction<'_>,
    heads: impl IntoIterator<Item = &'a str>,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM inbox_move_hold_claim WHERE claim IN ('restart','move','replaced')",
        [],
    )?;
    tx.execute(
        "DELETE FROM inbox_dnd_layer WHERE layer='agent_self' OR (layer='move_hold'
         AND NOT EXISTS(SELECT 1 FROM inbox_move_hold_claim c
             WHERE c.agent_id=inbox_dnd_layer.agent_id AND c.claim='person'))",
        [],
    )?;
    tx.execute(
        "UPDATE inbox_dnd_interval AS i SET ended_at_ms=max(started_at_ms,?1)
         WHERE ended_at_ms IS NULL AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer d
             WHERE (d.agent_id=i.agent_id OR d.layer='user_fleet')
               AND (d.until_ms IS NULL OR d.until_ms>?1 OR d.layer='move_hold'))",
        [now],
    )?;
    for head in heads {
        let kept = tx.execute(
            "UPDATE inbox_move_hold_claim SET until_ms=NULL WHERE agent_id=?1 AND claim='person'",
            [head],
        )?;
        if kept == 0 {
            claims::set(tx, head, MoveHoldOwner::Person, None, now)?;
        }
        install_imported_move_hold(tx, head, now)?;
        crate::runner_head_session_hold::remember_unread_chat(tx, head)?;
    }
    open_episodes(tx, now)?;
    Ok(())
}

pub(crate) fn restored_replacement_sleep(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    let heads = tx
        .prepare("SELECT agent_id FROM replaced_computer_local_fonso")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for head in heads {
        claims::set(tx, &head, MoveHoldOwner::Replaced, None, now)?;
        install_imported_move_hold(tx, &head, now)?;
    }
    // Unlike live Sleep edits, the offline pass must not release any deliveries.
    open_episodes(tx, now)?;
    Ok(())
}

fn open_intervals(c: &Connection) -> rusqlite::Result<Vec<DndInterval>> {
    c.prepare(
        "SELECT episode_id,agent_id,started_at_ms,ended_at_ms FROM inbox_dnd_interval
         WHERE ended_at_ms IS NULL ORDER BY episode_id",
    )?
    .query_map([], row_to_interval)?
    .collect()
}

fn interval(c: &Connection, episode_id: i64) -> rusqlite::Result<DndInterval> {
    c.query_row(
        "SELECT episode_id,agent_id,started_at_ms,ended_at_ms FROM inbox_dnd_interval WHERE episode_id=?1",
        [episode_id],
        row_to_interval,
    )
}

fn covered_heads_sql() -> String {
    format!(
        "SELECT h.agent_id FROM (
             SELECT agent_id FROM agent WHERE {} AND terminal_reason IS NULL
                AND EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='user_fleet')
              UNION
              SELECT agent_id FROM inbox_dnd_layer WHERE agent_id!='') h
          WHERE NOT EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=h.agent_id)
            AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=h.agent_id)
         ORDER BY h.agent_id",
        super::HEAD_ROLE_SQL
    )
}

fn expiry_work_due_sql() -> String {
    format!(
        "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE until_ms<=?1)
         OR EXISTS(SELECT 1 FROM inbox_move_hold_claim WHERE until_ms<=?1)
         OR EXISTS({})
         OR EXISTS(SELECT 1 FROM ({}) h WHERE NOT EXISTS(
              SELECT 1 FROM inbox_dnd_interval i WHERE i.agent_id=h.agent_id AND i.ended_at_ms IS NULL))",
        claim::UNCOVERED_DND_INTERVALS,
        covered_heads_sql()
    )
}

/// Opens an episode at `now` for every head under effective DND that has no
/// open episode. A fleet layer covers every live head; a per-agent layer covers
/// its own head. A head registered while the fleet layer was already active
/// gets its episode at the first DND commit that sees it.
fn open_episodes(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<Vec<String>> {
    let heads = tx
        .prepare(&covered_heads_sql())?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut started = Vec::new();
    for head in heads {
        let inserted = tx.execute(
            "INSERT INTO inbox_dnd_interval(agent_id,started_at_ms,move_hold_only)
             SELECT ?1,?2,NOT EXISTS(SELECT 1 FROM inbox_dnd_layer
                 WHERE layer!='move_hold' AND (layer='user_fleet' OR agent_id=?1))
             WHERE NOT EXISTS(
                 SELECT 1 FROM inbox_dnd_interval WHERE agent_id=?1 AND ended_at_ms IS NULL)",
            params![head, now],
        )?;
        if inserted != 0 {
            started.push(head);
        }
    }
    // Once a user or agent layer participates, keep that provenance even if
    // it ends before the move hold. Layer rows themselves are deleted on expiry.
    tx.execute(
        "UPDATE inbox_dnd_interval SET move_hold_only=0
         WHERE ended_at_ms IS NULL AND move_hold_only=1
            AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=inbox_dnd_interval.agent_id)
           AND EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer!='move_hold'
               AND (layer='user_fleet' OR agent_id=inbox_dnd_interval.agent_id))",
        [],
    )?;
    Ok(started)
}

#[cfg(test)]
mod scheduler_tests {
    use super::*;

    #[test]
    fn dnd_expiry_closes_an_orphaned_interval_without_any_due_layer() {
        let dir = crate::ScratchDir::new("dnd-orphan-expiry");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "dnd-orphan-expiry",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head", "pi", "session")
            .unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('head',10)",
                    [],
                )
            })
            .unwrap();

        let change = store.inbox_dnd_commit_expiries(30).unwrap();
        assert_eq!(change.ended.len(), 1);
        assert_eq!(change.ended[0].ended_at_ms, Some(30));
        assert_eq!(store.inbox_dnd_effective_age("head", 10, 50).unwrap(), 20);
    }

    #[test]
    fn dnd_expiry_gate_is_indexed_and_preserves_late_heads_and_expiry() {
        let dir = crate::ScratchDir::new("dnd-expiry-gate");
        let store = std::sync::Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "dnd-expiry-gate",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let due = |now| {
            store
                .with_read(|c| c.query_row(&expiry_work_due_sql(), [now], |r| r.get::<_, bool>(0)))
                .unwrap()
        };
        assert!(!due(100));
        store
            .register_inbox_test_head("first", "pi", "first-session")
            .unwrap();
        store
            .inbox_dnd_set(&DndLayerKey::UserFleet, 1_000, 100)
            .unwrap()
            .unwrap();
        assert!(!due(200), "an active layer already has its episode");
        store
            .register_inbox_test_head("late", "pi", "late-session")
            .unwrap();
        assert!(due(200), "a newly registered head needs an episode");
        assert_eq!(
            store.inbox_dnd_commit_expiries(200).unwrap().started,
            ["late"]
        );
        assert!(!due(999));
        let held = store.hold_writer_for_test("test.idle_dnd_writer_holder");
        let reader = store.clone();
        let (send, receive) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            send.send(reader.inbox_dnd_commit_expiries(999)).unwrap();
        });
        let result = receive.recv_timeout(std::time::Duration::from_secs(2));
        drop(held);
        thread.join().unwrap();
        let idle = result
            .expect("an active layer with its episode needs no writer")
            .unwrap();
        assert!(idle.started.is_empty() && idle.ended.is_empty());
        assert!(due(1_000), "expiry is inclusive");
        assert_eq!(
            store.inbox_dnd_commit_expiries(1_000).unwrap().ended.len(),
            2
        );
        assert!(!due(1_000));
        store
            .with_read(|c| {
                let plan = c
                    .prepare(&format!("EXPLAIN QUERY PLAN {}", expiry_work_due_sql()))?
                    .query_map([200], |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n");
                assert!(plan.contains("inbox_dnd_layer_expiry"), "{plan}");
                assert!(plan.contains("inbox_dnd_open_interval"), "{plan}");
                assert!(
                    !plan.lines().any(|line| line == "SCAN i"
                        || (line.starts_with("SCAN i ")
                            && !line.contains("USING INDEX inbox_dnd_open_interval"))),
                    "{plan}"
                );
                Ok(())
            })
            .unwrap();
    }
}

/// Commits overdue expiry writes, in `until_ms` order, and reports the episodes
/// they closed. The expiry itself, including the release record an episode end
/// creates, is `claim::expire_dnd`, the same write claims and startup recovery
/// commit first.
fn expire(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<Vec<DndInterval>> {
    let before = open_intervals(tx)?;
    claim::expire_dnd(tx, now)?;
    before
        .into_iter()
        .map(|open| interval(tx, open.episode_id))
        .filter(|row| !matches!(row, Ok(row) if row.ended_at_ms.is_none()))
        .collect()
}

/// The layer-set event of the release-record table: a set cancels the head's
/// `open` record and any `claimed` record whose attempt has not reached
/// `sending`. That attempt is abandoned, so its members take unsent return and
/// a late renderer or executor is fenced by the bytes-commit and `sending`
/// compare-and-sets. A record whose attempt is `sending` is left alone; its
/// in-flight delivery resolves normally. In the stored state names `pending` is
/// an open record and `in_flight` a claimed one.
fn cancel_releases(
    tx: &Transaction<'_>,
    key: &DndLayerKey,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let (_, agent_id) = key.parts();
    let records = tx
        .prepare(
            "SELECT r.release_id,r.state,r.attempt_id,a.phase FROM inbox_release r
             LEFT JOIN inbox_attempt a ON a.attempt_id=r.attempt_id
             WHERE r.state IN ('pending','in_flight') AND (?1='' OR r.agent_id=?1)
             ORDER BY r.created_at_ms,r.release_id",
        )?
        .query_map([agent_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut cancelled = Vec::new();
    for (release_id, state, attempt_id, phase) in records {
        let cancel = match (state.as_str(), phase.as_deref()) {
            ("pending", _) => true,
            ("in_flight", Some("claimed" | "ready")) => {
                attempt::abandon(tx, attempt_id.as_deref().unwrap_or_default(), now)?;
                true
            }
            // A sending attempt resolves on its own receipt. Records attached to
            // a settled or abandoned attempt are left untouched here.
            _ => false,
        };
        if cancel {
            tx.execute(
                "UPDATE inbox_release SET state='cancelled',closed_at_ms=?2 WHERE release_id=?1",
                params![release_id, now],
            )?;
            cancelled.push(release_id);
        }
    }
    Ok(cancelled)
}

/// Effective age of a producer clock started at `since_ms` for `agent_id`:
/// wall age minus its overlap with that head's DND intervals. It first commits
/// overdue expiry writes, so an episode past its `until_ms` stops counting at
/// `until_ms` rather than at `now_ms`. Overlapping intervals are counted once.
pub(crate) fn effective_age_tx(
    tx: &Transaction<'_>,
    agent_id: &str,
    since_ms: i64,
    now_ms: i64,
) -> rusqlite::Result<i64> {
    claim::expire_dnd(tx, now_ms)?;
    effective_age_after_expiry(tx, agent_id, since_ms, now_ms)
}

/// Count covered time from a snapshot with no expiry work still due.
pub(super) fn effective_age_after_expiry(
    conn: &Connection,
    agent_id: &str,
    since_ms: i64,
    now_ms: i64,
) -> rusqlite::Result<i64> {
    let spans = dnd_spans(conn, agent_id, since_ms, now_ms)?;
    Ok(age_outside(spans, since_ms, now_ms))
}

/// The DND episodes of a head that touch the time from `since_ms` to `now_ms`.
pub(crate) fn dnd_spans(
    conn: &Connection,
    agent_id: &str,
    since_ms: i64,
    now_ms: i64,
) -> rusqlite::Result<Vec<(i64, i64)>> {
    conn.prepare(
        "SELECT started_at_ms, COALESCE(ended_at_ms,?3) FROM inbox_dnd_interval
         WHERE agent_id=?1 AND started_at_ms<?3 AND COALESCE(ended_at_ms,?3)>?2",
    )?
    .query_map(params![agent_id, since_ms, now_ms], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?
    .collect()
}

/// The time from `since_ms` to `now_ms` outside `spans`. Overlapping spans count once.
pub(crate) fn age_outside(mut spans: Vec<(i64, i64)>, since_ms: i64, now_ms: i64) -> i64 {
    spans.sort_unstable();
    let mut age = 0_i64;
    let mut covered_to = since_ms;
    for (start, end) in spans {
        age += (start.min(now_ms) - covered_to).max(0);
        covered_to = covered_to.max(end);
    }
    age + (now_ms - covered_to).max(0)
}

impl AlfonsoCoreStore {
    /// Sets or replaces one DND layer. In the same transaction it first commits
    /// overdue expiry writes, opens an episode for every head this layer puts
    /// into effective DND, and cancels release records per the layer-set event.
    pub fn inbox_dnd_set(
        &self,
        key: &DndLayerKey,
        until_ms: impl Into<Option<i64>>,
        now: i64,
    ) -> Result<Result<DndSetReply, DndRefusal>, CoreStoreError> {
        self.inbox_dnd_set_for(key, until_ms.into(), now, MoveHoldOwner::Restart)
    }

    pub fn inbox_dnd_set_for(
        &self,
        key: &DndLayerKey,
        until_ms: Option<i64>,
        now: i64,
        owner: MoveHoldOwner,
    ) -> Result<Result<DndSetReply, DndRefusal>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let reply = Self::inbox_dnd_set_for_tx(&tx, key, until_ms, now, owner)?;
            if reply.is_err() {
                return Ok(reply);
            }
            tx.commit()?;
            Ok(reply)
        })
    }

    /// Share layer-set bookkeeping with upgrades that must retire legacy state
    /// atomically with establishing the replacement hold.
    pub(crate) fn inbox_dnd_set_tx(
        tx: &Transaction<'_>,
        key: &DndLayerKey,
        until_ms: impl Into<Option<i64>>,
        now: i64,
    ) -> rusqlite::Result<Result<DndSetReply, DndRefusal>> {
        Self::inbox_dnd_set_for_tx(tx, key, until_ms.into(), now, MoveHoldOwner::Restart)
    }

    pub(crate) fn inbox_dnd_set_for_tx(
        tx: &Transaction<'_>,
        key: &DndLayerKey,
        until_ms: Option<i64>,
        now: i64,
        owner: MoveHoldOwner,
    ) -> rusqlite::Result<Result<DndSetReply, DndRefusal>> {
        let (layer, agent_id) = key.parts();
        let move_hold = layer == "move_hold";
        let allows_indefinite = match key {
            DndLayerKey::MoveHold(_) => owner != MoveHoldOwner::Restart,
            DndLayerKey::UserAgent(_) | DndLayerKey::UserFleet => owner == MoveHoldOwner::Person,
            DndLayerKey::AgentSelf(_) => false,
        };
        if until_ms.is_none() && !allows_indefinite {
            return Ok(Err(DndRefusal::MissingDeadline));
        }
        if until_ms.is_some_and(|until| until <= now) {
            return Ok(Err(DndRefusal::UntilNotInFuture));
        }
        if matches!(key, DndLayerKey::AgentSelf(_))
            && until_ms.is_some_and(|until| until > now.saturating_add(AGENT_DND_MAX_MS))
        {
            return Ok(Err(DndRefusal::AgentLayerTooLong {
                max_until_ms: now.saturating_add(AGENT_DND_MAX_MS),
            }));
        }
        if !agent_id.is_empty() && (!move_hold || owner == MoveHoldOwner::Person) {
            crate::agent_move::refuse_released(tx, agent_id)?;
        }
        if !agent_id.is_empty() && !live_head(tx, agent_id)? {
            return Ok(Err(DndRefusal::UnknownHead));
        }
        expire(tx, now)?;
        let (replaced_until_ms, deadline, held_by) = if move_hold {
            let prior = claims::set(tx, agent_id, owner, until_ms, now)?;
            if owner == MoveHoldOwner::Person {
                crate::runner_head_session_hold::remember_unread_chat(tx, agent_id)?;
            }
            let claims = move_hold_claims(tx, agent_id)?;
            (prior, claims::deadline(&claims), claims)
        } else {
            let prior = tx
                .query_row(
                    "SELECT until_ms FROM inbox_dnd_layer WHERE layer=?1 AND agent_id=?2",
                    params![layer, agent_id],
                    |r| r.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten();
            (prior, until_ms, Vec::new())
        };
        tx.execute(
            "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
             VALUES(?1,?2,?3,?4,?4)
             ON CONFLICT(layer,agent_id) DO UPDATE SET until_ms=excluded.until_ms,
                 updated_at_ms=excluded.updated_at_ms",
            params![layer, agent_id, deadline, now],
        )?;
        let started = open_episodes(tx, now)?;
        let cancelled_releases = cancel_releases(tx, key, now)?;
        if matches!(key, DndLayerKey::MoveHold(_)) {
            crate::head_reader::close_head(tx, agent_id, "head_moved", now)?;
            // Abandon attempts claimed before the hold committed, so their
            // renderers and senders can no longer advance them to sending.
            // A send already in progress must resolve on its own receipt.
            let attempts = tx
                .prepare(
                    "SELECT attempt_id FROM inbox_attempt
                WHERE target_kind='head' AND target_id=?1 AND phase IN ('claimed','ready')",
                )?
                .query_map([agent_id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for id in attempts {
                attempt::abandon(tx, &id, now)?;
            }
        }
        Ok(Ok(DndSetReply {
            replaced_until_ms,
            started,
            cancelled_releases,
            held_by,
        }))
    }

    pub(crate) fn sync_computer_replacement_claims_tx(
        tx: &Transaction<'_>,
        state: crate::replaced_computer::ReplacementState,
        now: i64,
    ) -> rusqlite::Result<()> {
        use crate::replaced_computer::ReplacementState;
        if state != ReplacementState::Replaced {
            return Ok(());
        }
        let agents: Vec<String> = tx
            .prepare(
                "SELECT a.agent_id FROM replaced_computer_local_fonso a
                 WHERE NOT EXISTS(SELECT 1 FROM inbox_move_hold_claim h
                     WHERE h.agent_id=a.agent_id AND h.claim='replaced')",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for agent in agents {
            let key = DndLayerKey::MoveHold(agent);
            let _ = Self::inbox_dnd_set_for_tx(tx, &key, None, now, MoveHoldOwner::Replaced)?;
        }
        Ok(())
    }

    /// Restore a temporarily extended user layer (or clear it), but only if
    /// the layer still has the temporary deadline.
    pub fn inbox_dnd_restore_user_agent(
        &self,
        agent_id: &str,
        expected_until_ms: i64,
        previous_until_ms: Option<i64>,
        now: i64,
    ) -> Result<DndRestore, CoreStoreError> {
        let key = DndLayerKey::UserAgent(agent_id.to_owned());
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let unchanged = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer
                 WHERE layer='user_agent' AND agent_id=?1 AND until_ms=?2)",
                params![agent_id, expected_until_ms],
                |r| r.get::<_, bool>(0),
            )?;
            if !unchanged {
                return Ok(DndRestore::ChangedSince);
            }
            if let Some(previous) = previous_until_ms.filter(|previous| *previous > now) {
                if Self::inbox_dnd_set_tx(&tx, &key, previous, now)?.is_ok() {
                    tx.commit()?;
                    return Ok(DndRestore::Restored);
                }
            }
            Self::inbox_dnd_clear_tx(&tx, &key, now)?;
            tx.commit()?;
            Ok(DndRestore::Cleared)
        })
    }

    /// Clears one layer at `now`. If that leaves a head with no active layer,
    /// its episode ends at `now`; if the head has due, unexpired, non-exempt
    /// pending items including at least one wake, the release record is created in this
    /// transaction. Overdue expiry writes commit first, so a layer that
    /// had already expired ends its episode at its own `until_ms`.
    pub fn inbox_dnd_clear(
        &self,
        key: &DndLayerKey,
        now: i64,
    ) -> Result<DndChange, CoreStoreError> {
        self.inbox_dnd_clear_for(key, now, MoveHoldOwner::Restart)
    }

    pub fn inbox_dnd_clear_for(
        &self,
        key: &DndLayerKey,
        now: i64,
        owner: MoveHoldOwner,
    ) -> Result<DndChange, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let change = Self::inbox_dnd_clear_for_tx(&tx, key, now, owner)?;
            tx.commit()?;
            Ok(change)
        })
    }

    /// Ends the person's Sleep on the Fonso whose current chat on this computer
    /// is `(runner, harness, session)` when that Sleep was last set before
    /// `written_at_ms`. Only the `person` claim of the `move_hold` layer ends; a
    /// `move` or `restart` claim stays, and so does ordinary do-not-disturb.
    /// On a replaced computer a person writing does not lift even their own Sleep.
    ///
    /// A future `written_at_ms` counts as `now`, and repeating a call changes
    /// nothing because the Sleep claim is already gone. `woke` is true only
    /// when this call deleted an unexpired `person` claim; `held` reports a
    /// remaining unexpired `move`, `restart` or `replaced` claim.
    pub fn inbox_person_wrote(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
        written_at_ms: i64,
        now: i64,
    ) -> Result<PersonWroteReply, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            // Overdue expiries commit first, as on every DND set and clear, so a
            // Sleep whose deadline already passed never counts as woken here.
            expire(&tx, now)?;
            let reply = Self::inbox_person_wrote_tx(
                &tx,
                runner,
                harness,
                session,
                written_at_ms.min(now),
                now,
            )?;
            tx.commit()?;
            Ok(reply)
        })
    }

    fn inbox_person_wrote_tx(
        tx: &Transaction<'_>,
        runner: &str,
        harness: &str,
        session: &str,
        written_at_ms: i64,
        now: i64,
    ) -> rusqlite::Result<PersonWroteReply> {
        if session.is_empty() {
            return Ok(PersonWroteReply::default());
        }
        // Apps find a Fonso's chat through its live residence. A runner binding
        // (or head registration) names the runner module serving that same
        // chat; broca is the only harness with one fixed runner module. Limit
        // to two so two owners of one chat read as ambiguous, never a guess.
        let candidates = tx
            .prepare_cached(&format!(
                "SELECT a.agent_id FROM agent a
                  LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
                    AND b.harness=a.residence_harness
                    AND b.native_session=json_extract(a.residence_address_json,'$.session')
                  LEFT JOIN entorhinal_head_registration r ON r.agent_id=a.agent_id
                    AND r.harness=a.residence_harness
                    AND r.native_session=json_extract(a.residence_address_json,'$.session')
                    AND r.may_have_registered=1 AND r.runner IS NOT NULL AND r.runner<>''
                 WHERE a.terminal_reason IS NULL AND a.residence_state='live'
                   AND a.role IN {}
                   AND a.residence_harness=?2
                   AND json_extract(a.residence_address_json,'$.session')=?3
                   AND EXISTS(SELECT 1 FROM machine_binding m
                        WHERE m.machine_id=a.residence_machine_id AND m.binding_kind='local')
                   AND ?1=COALESCE(b.runner_module, r.runner, CASE WHEN ?2='broca' THEN 'broca' END)
                 ORDER BY a.agent_id LIMIT 2",
                crate::agent_registry::fonso_roles_sql!()
            ))?
            .query_map(params![runner, harness, session], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let [agent_id] = candidates.as_slice() else {
            return Ok(PersonWroteReply::default());
        };
        if crate::replaced_computer::active(tx)?
            && move_hold_claims(tx, agent_id)?
                .iter()
                .any(|claim| claim.claim == MoveHoldOwner::Replaced)
        {
            return Ok(PersonWroteReply {
                woke: false,
                held: true,
            });
        }
        if crate::entorhinal_residence::not_held_here(tx, agent_id)? {
            return Ok(PersonWroteReply::default());
        }

        // Compare and delete in one statement inside one Immediate transaction:
        // another writer cannot re-set the Sleep between them. While a move
        // freeze stands, the claim's own fence trigger forbids deleting it.
        let woke = tx.execute(
            "DELETE FROM inbox_move_hold_claim
              WHERE agent_id=?1 AND claim='person'
                AND (until_ms IS NULL OR until_ms>?2)
                AND COALESCE(set_at_ms,created_at_ms)<?3
                AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f
                    WHERE f.agent_id=inbox_move_hold_claim.agent_id)",
            params![agent_id, now, written_at_ms],
        )? != 0;
        let held_by = move_hold_claims(tx, agent_id)?;
        if woke {
            // Same post-clear bookkeeping as a person's Wake on move_hold
            // (`inbox_dnd_clear_for_tx`): once no claims remain, the layer
            // expires at `now` and the DND episode ends, which resumes paused
            // item clocks and writes the release that sends what waited.
            refresh_move_hold(tx, agent_id, &held_by, now, now)?;
            expire(tx, now)?;
            open_episodes(tx, now)?;
        }
        let held = crate::fonso_admission::wait(tx, agent_id)?.is_some()
            || held_by.iter().any(|claim| {
                matches!(claim.claim, MoveHoldOwner::Restart | MoveHoldOwner::Move)
                    && claim.until_ms.is_none_or(|until| until > now)
            });
        Ok(PersonWroteReply { woke, held })
    }

    pub(crate) fn inbox_dnd_clear_tx(
        tx: &Transaction<'_>,
        key: &DndLayerKey,
        now: i64,
    ) -> rusqlite::Result<DndChange> {
        Self::inbox_dnd_clear_for_tx(tx, key, now, MoveHoldOwner::Restart)
    }

    pub(crate) fn inbox_dnd_clear_for_tx(
        tx: &Transaction<'_>,
        key: &DndLayerKey,
        now: i64,
        owner: MoveHoldOwner,
    ) -> rusqlite::Result<DndChange> {
        let (layer, agent_id) = key.parts();
        let move_hold = layer == "move_hold";
        if !agent_id.is_empty() && (!move_hold || owner == MoveHoldOwner::Person) {
            crate::agent_move::refuse_released(tx, agent_id)?;
        }
        let mut ended = expire(tx, now)?;
        // A clear is an expiry write at its own commit time: it reuses the
        // expiry path so the episode end and its release record are built
        // by the same code.
        let (cleared, held_by) = if move_hold {
            // The person's Wake can cancel a restart hold, but not a move.
            let mut cleared = tx.execute(
                "DELETE FROM inbox_move_hold_claim
                 WHERE agent_id=?1 AND (claim=?2 OR (?2='person' AND claim='restart'))",
                params![agent_id, owner.as_str()],
            )? != 0;
            let held_by = move_hold_claims(tx, agent_id)?;
            if cleared || owner == MoveHoldOwner::Person {
                // Holds created before claims existed also need to expire on Wake.
                let refreshed = refresh_move_hold(tx, agent_id, &held_by, now, now)?;
                cleared |= held_by.is_empty() && refreshed != 0;
            }
            (cleared, held_by)
        } else {
            (tx.execute(
                "UPDATE inbox_dnd_layer SET until_ms=?3,updated_at_ms=?3 WHERE layer=?1 AND agent_id=?2",
                params![layer, agent_id, now],
            )? != 0, Vec::new())
        };
        if cleared {
            ended.extend(expire(tx, now)?);
        }
        let started = open_episodes(tx, now)?;
        Ok(DndChange {
            cleared,
            ended,
            started,
            held_by,
        })
    }

    /// Commits the expiry writes due at `now`; the scheduler calls it at each
    /// layer's `until_ms` (see [`Self::inbox_dnd_next_expiry`]). It also
    /// opens an episode for a head that came under an active fleet layer after
    /// that layer was set.
    pub fn inbox_dnd_commit_expiries(&self, now: i64) -> Result<DndChange, CoreStoreError> {
        // Active layers with an existing episode need no writes either. Check
        // for both due expiries and newly covered heads on a reader, then judge
        // them again in the transaction before changing anything.
        let due: bool =
            self.with_read(|c| c.query_row(&expiry_work_due_sql(), [now], |r| r.get(0)))?;
        if !due {
            return Ok(DndChange::default());
        }
        self.with_inbox_writer("dnd_expiries", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let ended = expire(&tx, now)?;
            let started = open_episodes(&tx, now)?;
            tx.commit()?;
            Ok(DndChange {
                cleared: false,
                ended,
                started,
                held_by: Vec::new(),
            })
        })
    }

    /// The earliest stored `until_ms`, for arming the scheduler's expiry timer.
    pub fn inbox_dnd_next_expiry(&self) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT min(until_ms) FROM (SELECT until_ms FROM inbox_dnd_layer
                UNION ALL SELECT until_ms FROM inbox_move_hold_claim)",
                [],
                |r| r.get(0),
            )
        })
    }

    /// Every stored layer. A layer is active until its clear or expiry write
    /// commits, so an overdue layer is still listed until then.
    pub fn inbox_dnd_layers(&self) -> Result<Vec<DndLayer>, CoreStoreError> {
        self.with_read(|c| {
            let layers = c.prepare(
                "SELECT layer,agent_id,until_ms,created_at_ms,updated_at_ms FROM inbox_dnd_layer
                 ORDER BY until_ms,layer,agent_id",
            )?
            .query_map([], row_to_layer)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
            layers_with_claims(c, layers)
        })
    }

    /// The active layers that apply to one head: the fleet layer and its own.
    pub fn inbox_dnd_layers_for(&self, agent_id: &str) -> Result<Vec<DndLayer>, CoreStoreError> {
        if let Some(layers) = super::read_cache::dnd_layers(self, agent_id) {
            return Ok(layers);
        }
        let revision = self.change_feed().current_seq();
        let layers = self.with_read(|c| {
            let layers = c.prepare(
                "SELECT layer,agent_id,until_ms,created_at_ms,updated_at_ms FROM inbox_dnd_layer
                 WHERE agent_id='' OR agent_id=?1 ORDER BY until_ms,layer",
            )?
            .query_map([agent_id], row_to_layer)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
            layers_with_claims(c, layers)
        })?;
        super::read_cache::remember_dnd_layers(self, agent_id, &layers, revision);
        Ok(layers)
    }

    /// The persisted DND episodes of one head, oldest first.
    pub fn inbox_dnd_intervals(&self, agent_id: &str) -> Result<Vec<DndInterval>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT episode_id,agent_id,started_at_ms,ended_at_ms FROM inbox_dnd_interval
                 WHERE agent_id=?1 ORDER BY started_at_ms,episode_id",
            )?
            .query_map([agent_id], row_to_interval)?
            .collect()
        })
    }

    /// See [`effective_age_tx`]. This commits overdue expiry writes first.
    pub fn inbox_dnd_effective_age(
        &self,
        agent_id: &str,
        since_ms: i64,
        now_ms: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_inbox_writer("dnd_effective_age", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let age = effective_age_tx(&tx, agent_id, since_ms, now_ms)?;
            tx.commit()?;
            Ok(age)
        })
    }
}
