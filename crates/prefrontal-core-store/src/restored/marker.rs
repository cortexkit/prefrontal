use std::collections::{BTreeMap, BTreeSet, HashSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::Restored;
use crate::store_time::{write_store_time, StoreTime};
use crate::{change_feed::RESTORED_KEY, fonso_admission::FonsoWait};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMarker {
    pub run: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_sha256: Option<String>,
    pub old_name: String,
    pub old_machine_id: String,
    pub copied_at_ms: i64,
    pub restored_at_ms: i64,
    pub this_computer: bool,
    pub done: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "RestoreChats::is_empty")]
    pub chats: RestoreChats,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub fonsos: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub deleted_fonsos: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub arrivals: BTreeSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreChats {
    pub switches: BTreeMap<String, RestoredSwitch>,
    pub agents: BTreeMap<String, RestoreAbortAnswer>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub abort_started: BTreeSet<String>,
}

#[derive(Default, PartialEq, Eq)]
pub struct RestoreScopeHolds {
    pub agents: BTreeSet<String>,
    pub scopes: HashSet<String>,
}

impl RestoreChats {
    fn is_empty(&self) -> bool {
        self.switches.is_empty() && self.agents.is_empty() && self.abort_started.is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestoredSwitch {
    Leave,
    Abort,
    Left,
    TakenBack,
    Missing,
    Kept,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestoreAbortAnswer {
    NothingHeld,
    LiftedOnRetry,
    Frozen,
    Left,
    SessionUnknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreStep {
    Machine,
    Residence,
    Folders,
    Chats,
}

impl RestoreStep {
    const ALL: [Self; 4] = [Self::Machine, Self::Residence, Self::Folders, Self::Chats];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Machine => "machine",
            Self::Residence => "residence",
            Self::Folders => "folders",
            Self::Chats => "chats",
        }
    }
}

impl RestoreMarker {
    pub fn is_done(&self, step: RestoreStep) -> bool {
        self.done.iter().any(|name| name == step.as_str())
    }

    pub fn is_finished(&self) -> bool {
        RestoreStep::ALL.into_iter().all(|step| self.is_done(step))
    }
}

impl AlfonsoCoreStore {
    pub fn restored_fonso_home_wait(
        &self,
        agent: &str,
    ) -> Result<Option<FonsoWait>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(marker) = read(conn)? else {
                return Ok(None);
            };
            home_wait(conn, &marker, agent)
        })
    }

    pub fn restored_scope_holds(&self) -> Result<RestoreScopeHolds, CoreStoreError> {
        self.with_read(|conn| {
            let Some(marker) = read(conn)? else { return Ok(RestoreScopeHolds::default()) };
            let agents: BTreeSet<_> =
                home_waits(conn, &marker, None, Moving::Allowed)?.into_keys().collect();
            if agents.is_empty() {
                return Ok(RestoreScopeHolds::default());
            }
            let encoded = serde_json::to_string(&agents).map_err(json_error)?;
            // A child's durable parent ref still counts if the normal live-row
            // read no longer joins it because the head was retired elsewhere.
            let scopes = conn.prepare_cached("WITH RECURSIVE held(ref) AS (
                SELECT scope_ref FROM session_scope WHERE kind='head' AND agent_id IN (SELECT value FROM json_each(?1))
                UNION SELECT s.scope_ref FROM held CROSS JOIN session_scope s
                    ON s.parent_ref=held.ref AND s.removed_at IS NULL
            ) SELECT ref FROM held")?.query_map([encoded], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
            Ok(RestoreScopeHolds { agents, scopes })
        })
    }

    pub fn record_confirmed_residence_deletion(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let mut changed = tx.execute(
                "DELETE FROM entorhinal_residence WHERE agent_id=?1",
                [agent],
            )? != 0;
            if let Some(mut marker) = read(&tx)?.filter(|m| m.fonsos.contains(agent)) {
                if marker.deleted_fonsos.insert(agent.to_owned()) {
                    write(&tx, &marker, now)?;
                    changed = true;
                }
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn restored_fonso_residence_wait(
        &self,
        agent: &str,
    ) -> Result<Option<crate::fonso_admission::FonsoWait>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(marker) = read(conn)?.filter(|m| m.fonsos.contains(agent)) else {
                return Ok(None);
            };
            if marker.deleted_fonsos.contains(agent) {
                return Ok(Some(crate::fonso_admission::FonsoWait::NotHere));
            }
            crate::fonso_admission::residence_since(conn, agent, marker.restored_at_ms)
        })
    }

    pub fn restored_marker(&self) -> Result<Option<RestoreMarker>, CoreStoreError> {
        self.with_read(read)
    }

    pub fn mark_restore_step_done(
        &self,
        run: &str,
        step: RestoreStep,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if let Some(mut marker) = read(&tx)? {
                if marker.run == run && !marker.is_done(step) {
                    marker.done.push(step.as_str().into());
                    marker.finished_at_ms = marker.is_finished().then_some(now);
                    write(&tx, &marker, now)?;
                }
            }
            tx.commit()
        })
    }
}

pub(crate) fn adopting_cut(
    conn: &Connection,
    marker: &RestoreMarker,
    agent: &str,
) -> rusqlite::Result<Option<String>> {
    if marker.arrivals.is_empty() {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT cut_id FROM agent_move_incoming WHERE agent_id=?1 AND phase='adopting'",
            [agent],
            |r| r.get::<_, String>(0),
        )
        .optional()?
        .filter(|cut| marker.arrivals.contains(cut)))
}

pub(crate) fn home_wait(
    conn: &Connection,
    marker: &RestoreMarker,
    agent: &str,
) -> rusqlite::Result<Option<FonsoWait>> {
    Ok(home_waits(conn, marker, Some(agent), Moving::Waits)?.remove(agent))
}

pub(crate) fn stationary_home_waits(
    conn: &Connection,
    marker: &RestoreMarker,
) -> rusqlite::Result<BTreeMap<String, FonsoWait>> {
    home_waits(conn, marker, None, Moving::Waits)
}

/// Whether a Fonso that lives here but is being moved counts as at home.
enum Moving {
    Waits,
    /// Its scope stays published during a later move, as every other Fonso's does.
    Allowed,
}

fn home_waits(
    conn: &Connection,
    marker: &RestoreMarker,
    agent: Option<&str>,
    moving: Moving,
) -> rusqlite::Result<BTreeMap<String, FonsoWait>> {
    if marker.fonsos.is_empty() && marker.arrivals.is_empty() {
        return Ok(BTreeMap::new());
    }
    let encode = |ids: &BTreeSet<String>| serde_json::to_string(ids).map_err(json_error);
    conn.prepare_cached("WITH restored_arrivals AS (
           SELECT i.cut_id,i.agent_id FROM json_each(?2) a JOIN agent_move_incoming i ON i.cut_id=a.value
            WHERE i.phase='adopting'
         ), heads(agent_id) AS (
           SELECT value FROM json_each(?1) UNION SELECT agent_id FROM restored_arrivals
         ), waits AS (
           SELECT h.agent_id, CASE
             WHEN h.agent_id IN (SELECT value FROM json_each(?3))
               OR e.status IN ('held_elsewhere','archived') THEN 1
             WHEN e.status='held_here' AND e.epoch>0 AND ?6 THEN 0
             WHEN e.status='held_here' AND e.epoch>0 AND NOT coalesce(e.moving,0)
               AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=h.agent_id)
               AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=h.agent_id)
               AND NOT EXISTS(SELECT 1 FROM agent_move_incoming i WHERE i.agent_id=h.agent_id AND i.phase<>'done'
                 AND i.cut_id NOT IN (SELECT cut_id FROM restored_arrivals)) THEN 0
             ELSE 2 END AS wait
           FROM heads h LEFT JOIN entorhinal_residence e ON e.agent_id=h.agent_id AND e.observed_at_ms>?4
           WHERE ?5 IS NULL OR h.agent_id=?5
         ) SELECT agent_id,wait FROM waits WHERE wait<>0")?
        .query_map(params![encode(&marker.fonsos)?, encode(&marker.arrivals)?, encode(&marker.deleted_fonsos)?, marker.restored_at_ms, agent, matches!(moving, Moving::Allowed)], |r| {
            Ok((r.get(0)?, if r.get::<_, i64>(1)? == 1 { FonsoWait::NotHere } else { FonsoWait::Residence }))
        })?.collect()
}

pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Option<RestoreMarker>> {
    let value: Option<String> = conn
        .query_row(
            "SELECT value_json FROM module_config WHERE key=?1",
            [RESTORED_KEY],
            |row| row.get(0),
        )
        .optional()?;
    value
        .map(|json| serde_json::from_str(&json).map_err(json_error))
        .transpose()
}

pub(crate) fn forget_confirmed_residence_deletion(
    conn: &Connection,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(mut marker) = read(conn)? {
        if marker.deleted_fonsos.remove(agent) {
            write(conn, &marker, now)?;
        }
    }
    Ok(())
}

pub(crate) fn forget_arriving_fonso(
    tx: &rusqlite::Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(mut marker) = read(tx)?.filter(|m| m.fonsos.contains(agent)) else {
        return Ok(());
    };
    marker.fonsos.remove(agent);
    marker.deleted_fonsos.remove(agent);
    marker.chats.agents.remove(agent);
    marker.chats.abort_started.remove(agent);
    super::forget_head_folder(tx, agent)?;
    // Drop the restore's sleep claims before installing the claims from the move.
    tx.execute(
        "DELETE FROM inbox_move_hold_claim WHERE agent_id=?1 AND claim IN ('replaced','person')",
        [agent],
    )?;
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_move_hold_claim WHERE agent_id=?1)",
        [agent],
        |r| r.get::<_, bool>(0),
    )? {
        crate::inbox::install_imported_move_hold(tx, agent, now)?;
    } else {
        tx.execute(
            "DELETE FROM inbox_dnd_layer WHERE agent_id=?1 AND layer='move_hold'",
            [agent],
        )?;
    }
    write(tx, &marker, now)
}

pub(crate) fn restored_move_chat_recovered(
    conn: &Connection,
    cut: &str,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(mut marker) = read(conn)?.filter(|m| m.arrivals.contains(cut)) {
        if marker.chats.agents.get(agent) == Some(&RestoreAbortAnswer::SessionUnknown) {
            marker.chats.agents.remove(agent);
            write(conn, &marker, now)?;
        }
    }
    Ok(())
}

pub(super) fn start(
    conn: &Connection,
    restored: &Restored<'_>,
    fonsos: BTreeSet<String>,
) -> rusqlite::Result<()> {
    let arrivals = crate::restore_check::incoming_cuts(conn)?
        .into_iter()
        .map(|(cut, _)| cut)
        .collect();
    write(
        conn,
        &RestoreMarker {
            run: restored.run.into(),
            document_sha256: restored.document_sha256.map(str::to_owned),
            old_name: restored.old_name.into(),
            old_machine_id: restored.old_machine_id.into(),
            copied_at_ms: restored.copied_at_ms,
            restored_at_ms: restored.now,
            this_computer: restored.this_computer,
            done: Vec::new(),
            finished_at_ms: None,
            chats: RestoreChats::default(),
            fonsos,
            deleted_fonsos: BTreeSet::new(),
            arrivals,
        },
        restored.now,
    )?;
    write_store_time(
        conn,
        &StoreTime {
            at: restored.now,
            computer: None,
        },
    )
}

pub(super) fn write(conn: &Connection, marker: &RestoreMarker, now: i64) -> rusqlite::Result<()> {
    let value = serde_json::to_string(marker).map_err(json_error)?;
    conn.execute(
        "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)
         ON CONFLICT(key) DO UPDATE SET value_json=?2,updated_at=?3",
        params![RESTORED_KEY, value, now],
    )?;
    Ok(())
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}
