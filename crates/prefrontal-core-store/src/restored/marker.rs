use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use super::Restored;
use crate::change_feed::RESTORED_KEY;
use crate::store_time::{write_store_time, StoreTime};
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
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreChats {
    pub switches: BTreeMap<String, RestoredSwitch>,
    pub agents: BTreeMap<String, RestoreAbortAnswer>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub abort_started: BTreeSet<String>,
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

pub(super) fn start(
    conn: &Connection,
    restored: &Restored<'_>,
    fonsos: BTreeSet<String>,
) -> rusqlite::Result<()> {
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
