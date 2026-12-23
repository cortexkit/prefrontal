//! Read-only observations from the rehearsal snapshots, not a legacy runtime reader.

use std::{collections::BTreeMap, path::Path};

use rusqlite::{Connection, OpenFlags};
use serde_json::Value;

use super::super::{error, PreparedPlan};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct FrozenBinding {
    pub agent: String,
    pub terminal: Option<String>,
    pub generation: i64,
    pub plan: Value,
    pub document: Value,
    pub history: Vec<Value>,
}

pub fn frozen_bindings(path: &Path) -> Result<Vec<FrozenBinding>, CoreStoreError> {
    let conn =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(error)?;
    let mut bindings = conn
        .prepare(
            "SELECT b.agent_id,a.terminal_reason,b.refresh_generation,b.plan_json,b.refresh_json
         FROM runner_head_binding b LEFT JOIN agent a USING(agent_id) ORDER BY b.agent_id",
        )
        .map_err(error)?;
    let mut history = conn.prepare(
        "SELECT json_object('generation',h.generation,'outcome',h.outcome,'policy',h.policy,
                'original_send_policy',h.original_send_policy,'requested_at_ms',h.requested_at_ms,
                'deferred_at_ms',h.deferred_at_ms,'immediate',h.immediate,'plan_identity',h.plan_identity,
                'snapshot',json(t.text_json),'has_snapshot',h.snapshot_id IS NOT NULL)
         FROM runner_head_refresh_history h LEFT JOIN runner_head_refresh_text t USING(snapshot_id)
         WHERE h.agent_id=?1 ORDER BY h.generation",
    ).map_err(error)?;
    let rows = bindings
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .map_err(error)?;
    rows.map(|row| {
        let (agent, terminal, generation, plan, document) = row.map_err(error)?;
        let history = history
            .query_map([&agent], |r| r.get::<_, String>(0))
            .map_err(error)?
            .map(|row| serde_json::from_str(&row.map_err(error)?).map_err(error))
            .collect::<Result<_, _>>()?;
        Ok(FrozenBinding {
            agent,
            terminal,
            generation,
            history,
            plan: serde_json::from_str(&plan).map_err(error)?,
            document: serde_json::from_str(&document).map_err(error)?,
        })
    })
    .collect()
}

impl AlfonsoCoreStore {
    pub fn rehearsal_plan_keys(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt =
                conn.prepare("SELECT content_key FROM runner_head_plan ORDER BY content_key")?;
            let keys = stmt.query_map([], |r| r.get(0))?.collect();
            keys
        })
    }

    /// Exercise bundle insertion and expansion even for plans that no journal
    /// or send row retains. Roll back every write.
    pub fn rehearsal_roundtrip_plans(
        &self,
        plans: &BTreeMap<String, Value>,
        mut verify: impl FnMut(&str, &Value, &Value),
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for (key, value) in plans {
                let prepared = PreparedPlan::new("rehearsal-only", value)
                    .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                prepared.insert(&tx)?;
                let expanded = self.expand_runner_head_plan_conn(&tx, key)?;
                if expanded.as_ref() != Some(value) || prepared.key() != key {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "plan roundtrip failed: {key}"
                    )));
                }
                let expanded = expanded.expect("checked expanded plan above");
                if expanded.to_string() != prepared.full_json() {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "plan bytes differed: {key}"
                    )));
                }
                verify(key, value, &expanded);
            }
            tx.rollback()
        })
    }
}

impl FrozenBinding {
    pub fn block_reason(&self) -> Result<(), CoreStoreError> {
        super::legacy::rehearsal_prepare(self)
    }
}
