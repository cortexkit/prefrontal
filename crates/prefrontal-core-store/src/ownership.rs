//! Ownership is stored once per work record, not resolved again on history reads.

use std::collections::BTreeMap;

use rusqlite::{params, Connection};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Copy)]
pub enum WorkControlTarget<'a> {
    Task(&'a str),
    Item(&'a str),
    Campaign(&'a str),
}

impl AlfonsoCoreStore {
    pub fn is_task_launcher(&self, agent: &str, task: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| owns_work(conn, agent, "task", task))
    }

    /// Checks ownership without resolving a caller-controlled session label.
    pub fn can_control_work(
        &self,
        agent: &str,
        target: WorkControlTarget<'_>,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| match target {
            WorkControlTarget::Task(id) => Ok(owns_work(conn, agent, "task", id)?
                || conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM work_item_executions x
                       JOIN work_items w ON w.id=x.work_item_id
                       JOIN work_owner o ON o.kind='consult' AND o.id=w.campaign_id
                       WHERE x.background_task_id=?1 AND o.agent_id=?2)",
                    params![id, agent],
                    |row| row.get(0),
                )?),
            // An item can have workers of two agents. Then no agent owns all of its
            // workers, and only the agent recorded for the item itself can settle it.
            WorkControlTarget::Item(id) => conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_items w
                   JOIN work_owner o ON o.kind='consult' AND o.id=w.campaign_id
                   WHERE w.id=?1 AND o.agent_id=?2)
                 OR (EXISTS(SELECT 1 FROM work_item_executions WHERE work_item_id=?1)
                   AND NOT EXISTS(SELECT 1 FROM work_item_executions x
                     LEFT JOIN work_owner o ON o.kind='task' AND o.id=x.background_task_id
                     WHERE x.work_item_id=?1 AND o.agent_id IS NOT ?2))
                 OR EXISTS(SELECT 1 FROM work_owner WHERE kind='item' AND id=?1 AND agent_id=?2)",
                params![id, agent],
                |row| row.get(0),
            ),
            WorkControlTarget::Campaign(id) => owns_work(conn, agent, "consult", id),
        })
    }
}

pub(crate) fn owns_work(
    conn: &Connection,
    agent: &str,
    kind: &str,
    id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_owner WHERE kind=?1 AND id=?2 AND agent_id=?3)",
        params![kind, id, agent],
        |row| row.get(0),
    )
}

#[cfg(test)]
#[path = "ownership_tests.rs"]
mod tests;

/// Residence fields are written on `agent` in legacy stores. Once the
/// `agent_residence` table exists, `agent` is a read-only view, so install
/// residence triggers on the physical writer instead.
pub(crate) fn install_bindings(conn: &Connection) -> rusqlite::Result<()> {
    let installed: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='session_owner')",
        [],
        |r| r.get(0),
    )?;
    if !installed {
        return Ok(());
    }
    let cut: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='agent_residence')",
        [],
        |r| r.get(0),
    )?;
    let table = if cut { "agent_residence" } else { "agent" };
    let triggers = conn
        .prepare("SELECT name, sql FROM main.sqlite_schema WHERE type='trigger' AND name GLOB 'ownership_*'")?
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
    let mut sql = String::new();
    for (name, table, condition, session, agent) in [
        (
            "scope",
            "session_scope",
            "NEW.agent_id IS NOT NULL AND NEW.bound_session IS NOT NULL",
            "NEW.bound_session",
            "NEW.agent_id",
        ),
        (
            "residence_session",
            table,
            "NEW.residence_address_json IS NOT NULL",
            "json_extract(NEW.residence_address_json,'$.session')",
            "NEW.agent_id",
        ),
        (
            "residence_lineage",
            table,
            "NEW.residence_address_json IS NOT NULL",
            "json_extract(NEW.residence_address_json,'$.lineage')",
            "NEW.agent_id",
        ),
        (
            "task_session",
            "manager_task",
            "NEW.session_id IS NOT NULL",
            "NEW.session_id",
            "(SELECT agent_id FROM work_owner WHERE kind='task' AND id=NEW.background_task_id)",
        ),
    ] {
        for op in ["INSERT", "UPDATE"] {
            let update = if name == "scope" {
                "UPDATE OF bound_session,agent_id"
            } else if name == "task_session" {
                "UPDATE OF session_id"
            } else {
                "UPDATE OF residence_address_json"
            };
            let event = if op == "UPDATE" { update } else { op };
            let changed = if op == "UPDATE" && name.starts_with("residence_") {
                // A harness/server change can keep the same session. Its work
                // already has owners; only a new session needs ownership records.
                format!(
                    " AND (NEW.agent_id IS NOT OLD.agent_id OR {session} IS NOT {})",
                    session.replace("NEW.", "OLD.")
                )
            } else {
                String::new()
            };
            let body = include_str!("ownership_binding.sql")
                .replace("@AGENT@", agent)
                .replace("@SESSION@", session);
            let name = format!("ownership_{name}_{op}");
            let definition = format!("CREATE TRIGGER {name} AFTER {event} ON {table} WHEN {condition}{changed} BEGIN {body} END");
            if triggers.get(&name) != Some(&definition) {
                sql.push_str(&format!("DROP TRIGGER IF EXISTS {name};\n{definition};\n"));
            }
        }
    }
    if sql.is_empty() {
        return Ok(());
    }
    // The identity cut already installs inside its migration transaction.
    // On boot, group all needed repairs into one transaction instead.
    if conn.is_autocommit() {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(&sql)?;
        tx.commit()
    } else {
        conn.execute_batch(&sql)
    }
}
