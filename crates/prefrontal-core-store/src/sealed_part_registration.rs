//! Which sealed parts Agents and Projects has on its list of a Fonso's data.
//!
//! A chat that switched harness left its older messages in sealed parts, and
//! only the chat's switches say which (`runner_head::switch_harness`). A move
//! or an archive collects a Fonso's data from a list in Agents and Projects. So
//! core sends that module the parts of every Fonso it holds, always as one
//! whole list, and this table keeps the list that was confirmed.
//!
//! When the source of a finished move or archive deletes its parts, the list
//! stays as it is: it went with the Fonso, and the next move starts from it. No
//! list is sent for a Fonso that this computer doesn't hold.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::runner_head::switch_harness::app::SealedHistory;
use crate::runner_history_release::with_merged_agents;
use crate::{agent_move::json_error, AlfonsoCoreStore, CoreStoreError};

/// A sealed part as a piece of a Fonso's data: the store it is in, and its name
/// there.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub struct KeptPart {
    pub store: String,
    pub locator: String,
}

/// A Fonso whose list has to be sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartsToRegister {
    pub agent_id: String,
    /// The whole list, sorted. `None` when the record of the chat's parts can't
    /// be read; "no parts" instead would take them off the list.
    pub parts: Option<Vec<KeptPart>>,
    pub attempts: i64,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct Registration {
    acknowledged: Option<Vec<KeptPart>>,
    refused: Option<Vec<KeptPart>>,
    attempts: i64,
    next_attempt_at_ms: i64,
    last_error: Option<String>,
}

fn load(c: &Connection, agent: &str) -> rusqlite::Result<Option<Registration>> {
    let list = |text: Option<String>| {
        text.map(|text| serde_json::from_str(&text).map_err(json_error))
            .transpose()
    };
    c.prepare_cached(
        "SELECT acknowledged_json,refused_json,attempts,next_attempt_at_ms,last_error
         FROM sealed_part_registration WHERE agent_id=?1",
    )?
    .query_row([agent], |row| {
        Ok(Registration {
            acknowledged: list(row.get(0)?)?,
            refused: list(row.get(1)?)?,
            attempts: row.get(2)?,
            next_attempt_at_ms: row.get(3)?,
            last_error: row.get(4)?,
        })
    })
    .optional()
}

/// The parts that the committed switches of `agents` name and that still exist,
/// or `None` when one of the switches can't be read. A chat's later list always
/// starts with the parts of its earlier one, so all switches together name
/// exactly the parts in the newest list of each chat.
fn parts_of(c: &Connection, agents: &[String]) -> rusqlite::Result<Option<Vec<KeptPart>>> {
    let mut parts = BTreeSet::new();
    let mut switches = c.prepare_cached(
        "SELECT sealed_json FROM runner_head_harness_switch
         WHERE agent_id=?1 AND phase='committed' AND history='sealed'",
    )?;
    let mut deleted = c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM runner_history_part_release
          WHERE store=?1 AND locator=?2 AND incarnation=?3 AND finished_at_ms IS NOT NULL)",
    )?;
    for agent in agents {
        let mut rows = switches.query([agent])?;
        while let Some(row) = rows.next()? {
            let sealed = row
                .get::<_, Option<String>>(0)?
                .and_then(|text| serde_json::from_str::<SealedHistory>(&text).ok());
            let Some(sealed) = sealed else {
                return Ok(None);
            };
            for part in sealed.parts {
                if !deleted.query_row([&part.store, &part.locator, &part.incarnation], |row| {
                    row.get::<_, bool>(0)
                })? {
                    parts.insert(KeptPart {
                        store: part.store,
                        locator: part.locator,
                    });
                }
            }
        }
    }
    Ok(Some(parts.into_iter().collect()))
}

/// The list Agents and Projects should have. The chat of an agent that was
/// merged into another one belongs to that other one.
fn kept_parts(c: &Connection, agent: &str) -> rusqlite::Result<Option<Vec<KeptPart>>> {
    let merged: bool = c
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND merged_into_agent_id IS NOT NULL)",
        )?
        .query_row([agent], |row| row.get(0))?;
    if merged {
        return Ok(Some(Vec::new()));
    }
    parts_of(c, &with_merged_agents(c, agent)?)
}

/// What a move of the agent takes along of its chat's sealed parts.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PartsOfAMove {
    None,
    /// Agents and Projects has confirmed exactly the parts of today.
    Registered,
    /// A move would leave parts behind, or the next computer wouldn't know them.
    Missing,
}

pub(crate) fn parts_of_a_move(c: &Connection, agent: &str) -> rusqlite::Result<PartsOfAMove> {
    let Some(kept) = kept_parts(c, agent)? else {
        return Ok(PartsOfAMove::Missing);
    };
    if kept.is_empty() {
        return Ok(PartsOfAMove::None);
    }
    // The package names only the agent's own switches. The computer it goes to
    // couldn't find the parts of an agent that was merged into it.
    let own = parts_of(c, &[agent.to_owned()])?;
    let acknowledged = load(c, agent)?.and_then(|row| row.acknowledged);
    Ok(
        if own.as_ref() == Some(&kept) && acknowledged.as_ref() == Some(&kept) {
            PartsOfAMove::Registered
        } else {
            PartsOfAMove::Missing
        },
    )
}

/// The Fonso arrives on this computer. What was confirmed while it lived here
/// before, or refused because it was away, says nothing about its list now.
pub(crate) fn forget_arrived(tx: &Transaction<'_>, agent: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM sealed_part_registration WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// The Fonsos this computer holds whose list differs from the confirmed one
    /// and may be sent at `now`.
    pub fn sealed_parts_to_register(
        &self,
        now: i64,
    ) -> Result<Vec<PartsToRegister>, CoreStoreError> {
        self.with_read(|c| {
            let agents: Vec<String> = c
                .prepare_cached(
                    "WITH RECURSIVE known(id) AS (
                       SELECT agent_id FROM runner_head_harness_switch
                         WHERE phase='committed' AND history='sealed'
                       UNION SELECT agent_id FROM sealed_part_registration
                       UNION SELECT a.merged_into_agent_id FROM agent a JOIN known ON a.agent_id=known.id
                         WHERE a.merged_into_agent_id IS NOT NULL)
                     SELECT id FROM known ORDER BY id",
                )?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut due = Vec::new();
            for agent_id in agents {
                let row = load(c, &agent_id)?;
                if row.as_ref().is_some_and(|row| row.next_attempt_at_ms > now) {
                    continue;
                }
                let parts = kept_parts(c, &agent_id)?;
                let settled = match (&parts, &row) {
                    (None, _) => false,
                    (Some(parts), None) => parts.is_empty(),
                    (Some(parts), Some(row)) => {
                        row.acknowledged.as_ref() == Some(parts)
                            || row.refused.as_ref() == Some(parts)
                    }
                };
                if settled || crate::entorhinal_residence::not_held_here(c, &agent_id)? {
                    continue;
                }
                let row = row.unwrap_or_default();
                due.push(PartsToRegister {
                    agent_id,
                    parts,
                    attempts: row.attempts,
                    last_error: row.last_error,
                });
            }
            Ok(due)
        })
    }

    pub fn record_sealed_parts_registered(
        &self,
        agent: &str,
        parts: &[KeptPart],
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO sealed_part_registration(agent_id,acknowledged_json) VALUES(?1,?2)",
                params![agent, serde_json::to_string(parts).map_err(json_error)?],
            )?;
            Ok(())
        })
    }

    /// Stop with this list. Only another list, or the Fonso's arrival on this
    /// computer, starts it again.
    pub fn record_sealed_parts_refused(
        &self,
        agent: &str,
        parts: &[KeptPart],
        code: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT OR REPLACE INTO sealed_part_registration(agent_id,refused_json,last_error) VALUES(?1,?2,?3)",
                params![agent, serde_json::to_string(parts).map_err(json_error)?, code],
            )?;
            Ok(())
        })
    }

    /// Try again later. The list may have been taken although its answer was
    /// lost, so from now on it isn't known which one Agents and Projects has.
    pub fn defer_sealed_parts_registration(
        &self,
        agent: &str,
        code: &str,
        next_attempt_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO sealed_part_registration(agent_id,attempts,next_attempt_at_ms,last_error)
                 VALUES(?1,1,?2,?3)
                 ON CONFLICT(agent_id) DO UPDATE SET acknowledged_json=NULL, refused_json=NULL,
                   attempts=attempts+1, next_attempt_at_ms=?2, last_error=?3",
                params![agent, next_attempt_at_ms, code],
            )?;
            Ok(())
        })
    }

    /// Drop the pauses of failed tries, because Agents and Projects is back.
    pub fn retry_sealed_parts_registrations_now(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE sealed_part_registration SET attempts=0, next_attempt_at_ms=0 WHERE attempts>0",
                [],
            )?;
            Ok(())
        })
    }
}
