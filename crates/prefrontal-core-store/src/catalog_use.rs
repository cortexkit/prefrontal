//! Durable requests and per-agent ordering for the catalog use index.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{agent_move, catalog_plan, catalog_reconcile, AlfonsoCoreStore, CoreStoreError};

mod lifecycle;
mod plan;
mod settle;
#[cfg(test)]
mod tests;

pub(crate) use lifecycle::*;
use plan::{enqueue_pages, plan_one, promote_detaches};
pub use settle::Outcome;

pub const PAGE_USES: usize = 256;
pub const INPUT_TABLES: &[&str] = &[
    "agent_configuration",
    "agent_configuration_item",
    "private_persona_pin",
    "agent_identity_replica_agent",
    "agent_runtime",
    "runner_head_binding",
    "entorhinal_residence",
    "agent_catalog_hire_fence",
    "hire_requests",
    "agent_move_freeze",
    "agent_move_incoming",
    "agent_move_incoming_fence",
    "agent_move_tombstone",
    "catalog_detach_clear",
    "catalog_use_sync_due",
    "catalog_use_request",
    "catalog_use_freezing",
];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PackageUse {
    pub package: String,
    pub incarnation: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Uses {
    pub persona: Option<PackageUse>,
    pub skills: BTreeSet<PackageUse>,
}

impl Uses {
    pub fn packages(&self) -> impl Iterator<Item = &PackageUse> {
        self.persona.iter().chain(&self.skills)
    }
}

#[derive(Debug)]
pub struct Candidate {
    pub agent_id: String,
    pub inputs: catalog_plan::Inputs,
    pub uses: Uses,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    Set {
        user: String,
        package: PackageUse,
    },
    Clear {
        user: String,
        package: PackageUse,
    },
    Sync {
        users: BTreeMap<String, Uses>,
        seen: Vec<PackageUse>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub key: String,
    pub operation: Operation,
}

// Store the input that produced each recomputed report. An answered permanent
// refusal suppresses that input, not a later configuration or projection.
#[derive(Debug, Serialize, Deserialize)]
struct Payload {
    operation: Operation,
    reports: BTreeMap<String, Report>,
    detach_input: Option<ReportInput>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Report {
    input: ReportInput,
    confirmed: Uses,
}

#[derive(Debug, Serialize, Deserialize)]
struct ReportInput {
    projection: (String, u64),
    application: catalog_plan::Inputs,
}

fn encode(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(agent_move::json_error)
}

fn decode<T: DeserializeOwned>(value: &str) -> rusqlite::Result<T> {
    serde_json::from_str(value).map_err(agent_move::json_error)
}

fn new_key(c: &Connection) -> rusqlite::Result<String> {
    c.query_row(
        "SELECT 'prefrontal-use-' || lower(hex(randomblob(16)))",
        [],
        |r| r.get(0),
    )
}

fn enqueue(
    c: &Connection,
    payload: &Payload,
    detach: Option<(i64, Option<String>)>,
) -> rusqlite::Result<()> {
    let (sequence, key) = detach.map_or((None, None), |(seq, key)| (Some(seq), key));
    let key = match key {
        Some(key) => key,
        None => new_key(c)?,
    };
    c.execute(
        "INSERT INTO catalog_use_request(request_key,payload_json,detach_sequence) VALUES(?1,?2,?3)",
        params![key, encode(payload)?, sequence],
    )?;
    match &payload.operation {
        Operation::Set { user, .. } | Operation::Clear { user, .. } => cover(c, user, &key)?,
        Operation::Sync { users, .. } => {
            for user in users.keys() {
                cover(c, user, &key)?;
            }
        }
    }
    Ok(())
}

fn cover(c: &Connection, user: &str, key: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO catalog_use_open VALUES(?1,?2)",
        params![user, key],
    )?;
    Ok(())
}

fn collect_agents(c: &Connection) -> rusqlite::Result<Vec<String>> {
    c.prepare_cached(
        "SELECT a.agent_id FROM agent a JOIN entorhinal_residence e USING(agent_id)
         WHERE a.terminal_reason IS NULL AND a.role IN ('head','workspace_head','hiree')
           AND e.status='held_here' AND coalesce(e.moving,0)=0
           AND NOT EXISTS(SELECT 1 FROM catalog_use_open o WHERE o.agent_id=a.agent_id)
           AND NOT EXISTS(SELECT 1 FROM catalog_use_state s WHERE s.agent_id=a.agent_id
                          AND (s.after_read OR s.after_residence))
         ORDER BY a.agent_id",
    )?
    .query_map([], |r| r.get(0))?
    .collect()
}

fn eligible(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(catalog_reconcile::reconcile_here(c, agent)?
        && !agent_move::reserved(c, agent)?
        && !catalog_reconcile::hire_in_progress(c, agent)?)
}

impl AlfonsoCoreStore {
    /// A stale use reply is held until the install target has been read again.
    pub fn catalog_use_read_due(&self) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_use_state WHERE after_read)",
                [],
                |row| row.get(0),
            )
        })
    }

    pub fn catalog_use_lock(&self) -> Option<BTreeMap<String, String>> {
        self.catalog_selection
            .lock()
            .expect("catalog selection lock")
            .as_ref()
            .map(|selection| selection.locked.clone())
    }

    pub fn catalog_use_agents(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut candidates = Vec::new();
            for agent in collect_agents(c)? {
                if eligible(c, &agent)? {
                    candidates.push(agent);
                }
            }
            Ok(candidates)
        })
    }

    /// Validate the projection and configuration inputs again under the writer
    /// before making any request durable. Queued detach clears always go first.
    pub fn plan_catalog_uses(
        &self,
        projection: &(String, u64),
        candidates: Vec<Candidate>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let current = self.read_catalog_projection();
            if *current != projection.1 || *current & 1 != 0 {
                return Ok(());
            }
            let selection = self
                .catalog_selection
                .lock()
                .expect("catalog selection lock");
            let Some(selection) = selection.as_ref() else {
                return Ok(());
            };
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            promote_detaches(&tx, projection)?;
            let mut syncs = Vec::new();
            for agent in candidates {
                if let Some(report) = plan_one(&tx, projection, agent, &selection.locked)? {
                    syncs.push(report);
                }
            }
            let seen = selection
                .locked
                .iter()
                .map(|(package, incarnation)| PackageUse {
                    package: package.clone(),
                    incarnation: incarnation.clone(),
                })
                .collect::<Vec<_>>();
            enqueue_pages(&tx, syncs, &seen)?;
            tx.commit()
        })
    }

    pub fn next_catalog_use(&self, now: i64) -> Result<Option<Request>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let settled = plan::settle_terminal_detaches(&tx)?;
            let available = tx.query_row(
                "SELECT request_key,payload_json,attempts,detach_sequence FROM catalog_use_request WHERE retry_at_ms<=?1
                 ORDER BY retry_at_ms,rowid LIMIT 1",
                [now],
                |r| Ok((r.get::<_, String>(0)?, decode::<Payload>(&r.get::<_, String>(1)?)?, r.get::<_, u32>(2)?, r.get::<_, Option<i64>>(3)?)),
            ).optional()?;
            let Some((key, payload, attempts, detach)) = available else {
                if settled {
                    tx.commit()?;
                }
                return Ok(None);
            };
            let projection = self.read_catalog_projection();
            if attempts == 0 {
                if !plan::dispatchable(&tx, &payload, detach.is_some(), self.change_feed.incarnation(), *projection)? {
                    tx.execute("DELETE FROM catalog_use_request WHERE request_key=?1", [&key])?;
                    tx.commit()?;
                    return Ok(None);
                }
                tx.execute("UPDATE catalog_use_request SET attempts=1 WHERE request_key=?1", [&key])?;
                if let Operation::Sync { users, .. } = &payload.operation {
                        for user in users.keys() {
                            tx.execute("DELETE FROM catalog_use_sync_due WHERE agent_id=?1", [user])?;
                            tx.execute("UPDATE catalog_use_state SET move_sync=0 WHERE agent_id=?1", [user])?;
                        }
                }
            }
            tx.commit()?;
            Ok(Some(Request { key, operation: payload.operation }))
        })
    }

    pub fn next_catalog_use_retry(&self) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT min(retry_at_ms) FROM catalog_use_request",
                [],
                |r| r.get(0),
            )
        })
    }
}
