//! Tool definitions captured in preflight live alongside the journal, not in the runner plan.

use std::collections::BTreeMap;

use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{error, journal, state, transaction, BoundHead, PreparedPlan};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

pub type ToolDefinitions = BTreeMap<String, Value>;

pub(super) fn write(
    conn: &Connection,
    agent: &str,
    generation: i64,
    tools: &ToolDefinitions,
) -> rusqlite::Result<()> {
    clear(conn, agent, generation)?;
    conn.execute(
        "INSERT INTO runner_head_tool_snapshot VALUES (?1,?2,'',NULL)",
        params![agent, generation],
    )?;
    for (name, tool) in tools {
        let body = prefrontal_core::rfc8785::canonical_json(tool)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let sha = format!("{:x}", Sha256::digest(body.as_bytes()));
        conn.execute(
            "INSERT OR IGNORE INTO runner_head_tool_definition VALUES (?1,?2)",
            params![sha, body],
        )?;
        conn.execute(
            "INSERT INTO runner_head_tool_snapshot VALUES (?1,?2,?3,?4)",
            params![agent, generation, name, sha],
        )?;
    }
    Ok(())
}

pub(super) fn clear(conn: &Connection, agent: &str, generation: i64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_head_tool_snapshot WHERE agent_id=?1 AND generation=?2",
        params![agent, generation],
    )?;
    Ok(())
}

pub(super) fn prune(conn: &Connection, agent: &str, applied: i64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_head_tool_snapshot WHERE agent_id=?1 AND generation<?2",
        params![agent, applied],
    )?;
    Ok(())
}

pub(super) fn read(
    conn: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<ToolDefinitions>> {
    read_fields(
        conn,
        agent,
        generation,
        "SELECT tool_name, body FROM runner_head_tool_snapshot
        JOIN runner_head_journal USING (agent_id,generation)
        LEFT JOIN runner_head_tool_definition ON definition_sha=sha
        WHERE agent_id=?1 AND generation=?2 AND outcome='accepted'",
        |row| super::json(row, 1),
    )
}

pub(super) fn read_hashes(
    conn: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<BTreeMap<String, String>>> {
    read_fields(
        conn,
        agent,
        generation,
        "SELECT tool_name, definition_sha FROM runner_head_tool_snapshot
        JOIN runner_head_journal USING (agent_id,generation)
        WHERE agent_id=?1 AND generation=?2 AND outcome='accepted'",
        |row| row.get(1),
    )
}

fn read_fields<T>(
    conn: &Connection,
    agent: &str,
    generation: i64,
    sql: &str,
    field: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Option<BTreeMap<String, T>>> {
    let mut query = conn.prepare_cached(sql)?;
    let mut rows = query.query(params![agent, generation])?;
    let mut complete = false;
    let mut tools = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let name: String = row.get(0)?;
        if name.is_empty() {
            complete = true;
        } else {
            tools.insert(name, field(row)?);
        }
    }
    Ok(complete.then_some(tools))
}

impl AlfonsoCoreStore {
    /// Stage the initial definitions with the same unadopted plan that the runner will fetch.
    pub fn seed_runner_head_tool_snapshot(
        &self,
        binding: &RunnerHeadBinding,
        tools: &ToolDefinitions,
    ) -> Result<(), CoreStoreError> {
        let plan_key = PreparedPlan::content_key(&binding.plan)?;
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if BoundHead::read(&tx, agent)?
                .is_some_and(|head| !head.terminal && !head.adopted && head.matches_plan(binding))
                && journal::plan_key(&tx, agent, 0)?.as_deref() == Some(plan_key.as_str())
                && state::read(&tx, agent)?
                    .is_some_and(|head| head.observed_applied_generation() == 0)
            {
                write(&tx, agent, 0, tools)?;
            }
            tx.commit()
        })
        .map_err(error)
    }

    pub fn runner_head_tool_snapshot(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<ToolDefinitions>, CoreStoreError> {
        self.with_read(|conn| read(conn, agent, generation))
            .map_err(error)
    }

    pub fn runner_head_tool_snapshots(
        &self,
        agent: &str,
        applied: i64,
        pending: i64,
    ) -> Result<Option<(ToolDefinitions, ToolDefinitions)>, CoreStoreError> {
        self.with_read(|conn| Ok(read(conn, agent, applied)?.zip(read(conn, agent, pending)?)))
            .map_err(error)
    }
}
