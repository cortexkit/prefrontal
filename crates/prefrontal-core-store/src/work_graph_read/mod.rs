//! Read-only rows behind `work.graph`: how one Athena consult, V1 spec campaign
//! or spec campaign ran. The module crate turns these rows into graph nodes;
//! this file only reads them, inside one read transaction so every row comes
//! from the same store snapshot.

use rusqlite::{params, Connection, OptionalExtension, Row};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

mod input_token;
pub use input_token::{GraphInput, ROW_SCOPED_INPUTS};

/// The SQL text of each read, exposed so a timing run against a store copy
/// executes exactly the statements the handler executes.
pub const ROOT_SQL: &str = include_str!("root.sql");
pub const PARTITIONS_SQL: &str = include_str!("partitions.sql");
pub const ATTEMPTS_SQL: &str = include_str!("attempts.sql");
pub const ROUNDS_SQL: &str = include_str!("rounds.sql");
pub const ITEMS_SQL: &str = include_str!("items.sql");
pub const DEPS_SQL: &str = include_str!("deps.sql");
pub const EXECUTIONS_SQL: &str = include_str!("executions.sql");
pub const MINTS_SQL: &str = include_str!("mints.sql");
pub const ASKS_SQL: &str = include_str!("asks.sql");

/// What an id names: a row in `consult` (Athena consults and spec campaigns).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphRoot {
    /// `consult`.
    pub source: String,
    pub id: String,
    /// `verdict`, `campaign`, or `spec`.
    pub consult_kind: String,
    pub phase: String,
    pub prompt: Option<String>,
    pub created_at: Option<i64>,
    pub terminal_reason: Option<String>,
    /// A V1 spec campaign's panel round cap (`campaign.spec_round_cap`): how
    /// many rounds it may run. `None` for consults and other campaign kinds.
    pub round_cap: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphPartition {
    pub partition_id: i64,
    pub generation: i64,
    pub active: bool,
    pub child_consult_id: Option<String>,
    pub created_at: i64,
    pub child_phase: Option<String>,
    pub child_terminal_reason: Option<String>,
    pub child_updated_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphAttempt {
    pub attempt_id: String,
    pub consult_id: String,
    pub phase: String,
    pub round: i64,
    pub subject_key: String,
    pub attempt_n: i64,
    pub replacement_n: i64,
    /// The runner-local session (`llm_attempt.session_id`), before the bind prefix.
    pub session_id: String,
    pub state: String,
    pub created_at: i64,
    pub sent_at: Option<i64>,
    pub settled_at: Option<i64>,
    pub model_key: Option<String>,
    pub variant: Option<String>,
    /// Only the error's machine code, never its message.
    pub error_code: Option<String>,
    /// The error's structured cause, when stored as a string.
    pub error_cause: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphRound {
    pub consult_id: String,
    pub round: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphItem {
    pub id: String,
    pub title: String,
    pub status: String,
    pub campaign_role: Option<String>,
    pub campaign_revision: Option<i64>,
    pub created_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphDep {
    pub from_id: String,
    pub to_id: String,
    pub dep_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphExecution {
    pub id: String,
    pub work_item_id: String,
    pub background_task_id: String,
    pub created_at: i64,
    pub terminal_state: Option<String>,
    pub terminalized_at: Option<i64>,
    pub task_state: Option<String>,
    /// The execution's immutable first start, not the current follow-up leg's start.
    pub started_at: Option<i64>,
    pub completed_at: Option<i64>,
    pub model_json: Option<String>,
    pub paused_at: Option<i64>,
    pub paused_reason: Option<String>,
    /// The code and the error text that a failed task ended with; `None` in
    /// every other state.
    pub terminal_reason: Option<String>,
    pub last_error: Option<String>,
    /// The task's progress with only its record of a provider's policy refusal.
    pub policy_refusal_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphMint {
    pub revision: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphAsk {
    pub request_id: String,
    pub scope: Option<String>,
    /// The convergence round explicitly recorded when the ask was filed.
    pub round: Option<i64>,
    pub purpose: String,
    pub asked_at: i64,
    pub answered_at: Option<i64>,
    pub canceled_at: Option<i64>,
    pub auto_proceeded_at: Option<i64>,
}

/// Every row `work.graph` reads for one consult or V1 campaign.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsultGraphRows {
    pub pauses: Vec<crate::ConsultPause>,
    pub partitions: Vec<GraphPartition>,
    /// Attempts of the root consult and of every partition child.
    pub attempts: Vec<GraphAttempt>,
    pub rounds: Vec<GraphRound>,
    pub items: Vec<GraphItem>,
    pub deps: Vec<GraphDep>,
    pub executions: Vec<GraphExecution>,
    pub mints: Vec<GraphMint>,
    pub asks: Vec<GraphAsk>,
}

fn rows<T>(
    conn: &Connection,
    sql: &str,
    param: &str,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<Vec<T>> {
    conn.prepare_cached(sql)?
        .query_map(params![param], map)?
        .collect()
}

/// Run `f` inside one read transaction unless the caller's connection is
/// already in one, so the separate statements below see one snapshot.
fn snapshot<T>(
    conn: &Connection,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    if !conn.is_autocommit() {
        return f(conn);
    }
    let tx = conn.unchecked_transaction()?;
    let out = f(&tx)?;
    tx.commit()?;
    Ok(out)
}

fn read_root(conn: &Connection, id: &str) -> rusqlite::Result<Option<GraphRoot>> {
    conn.prepare_cached(ROOT_SQL)?
        .query_row(params![id], |row| {
            Ok(GraphRoot {
                source: row.get(0)?,
                id: row.get(1)?,
                consult_kind: row.get(2)?,
                phase: row.get(3)?,
                prompt: row.get(4)?,
                created_at: row.get(5)?,
                terminal_reason: row.get(6)?,
                round_cap: row.get(7)?,
            })
        })
        .optional()
}

fn read_consult_rows(conn: &Connection, id: &str) -> rusqlite::Result<ConsultGraphRows> {
    let partitions = rows(conn, PARTITIONS_SQL, id, |row| {
        Ok(GraphPartition {
            partition_id: row.get(0)?,
            generation: row.get(1)?,
            active: row.get::<_, i64>(2)? != 0,
            child_consult_id: row.get(3)?,
            created_at: row.get(4)?,
            child_phase: row.get(5)?,
            child_terminal_reason: row.get(6)?,
            child_updated_at: row.get(7)?,
        })
    })?;
    let mut consult_ids = vec![id.to_owned()];
    consult_ids.extend(
        partitions
            .iter()
            .filter_map(|partition| partition.child_consult_id.clone()),
    );
    let consult_ids = serde_json::to_string(&consult_ids).expect("ids serialize");
    let attempts = rows(conn, ATTEMPTS_SQL, &consult_ids, |row| {
        Ok(GraphAttempt {
            attempt_id: row.get(0)?,
            consult_id: row.get(1)?,
            phase: row.get(2)?,
            round: row.get(3)?,
            subject_key: row.get(4)?,
            attempt_n: row.get(5)?,
            replacement_n: row.get(6)?,
            session_id: row.get(7)?,
            state: row.get(8)?,
            created_at: row.get(9)?,
            sent_at: row.get(10)?,
            settled_at: row.get(11)?,
            model_key: row.get(12)?,
            variant: row.get(13)?,
            error_code: row.get(14)?,
            error_cause: row.get(15)?,
        })
    })?;
    let rounds = rows(conn, ROUNDS_SQL, &consult_ids, |row| {
        Ok(GraphRound {
            consult_id: row.get(0)?,
            round: row.get(1)?,
            created_at: row.get(2)?,
        })
    })?;
    let items = rows(conn, ITEMS_SQL, id, item_row)?;
    let deps = rows(conn, DEPS_SQL, id, dep_row)?;
    let executions = rows(conn, EXECUTIONS_SQL, id, execution_row)?;
    let mints = rows(conn, MINTS_SQL, id, |row| {
        Ok(GraphMint {
            revision: row.get(0)?,
            created_at: row.get(1)?,
        })
    })?;
    let asks = rows(conn, ASKS_SQL, id, |row| {
        Ok(GraphAsk {
            request_id: row.get(0)?,
            scope: row.get(1)?,
            purpose: row.get(2)?,
            asked_at: row.get(3)?,
            answered_at: row.get(4)?,
            canceled_at: row.get(5)?,
            auto_proceeded_at: row.get(6)?,
            round: row.get(7)?,
        })
    })?;
    Ok(ConsultGraphRows {
        pauses: rows(conn,"SELECT pause_id,consult_id,paused_by,paused_at,reason,resume_requested_at,resumed_at,parent_pause_id FROM consult_pause WHERE resumed_at IS NULL AND (consult_id=?1 OR consult_id IN (SELECT child_consult_id FROM consult_partition WHERE parent_consult_id=?1))",id,crate::consult_pause::row_pause)?,
        partitions,
        attempts,
        rounds,
        items,
        deps,
        executions,
        mints,
        asks,
    })
}

fn item_row(row: &Row<'_>) -> rusqlite::Result<GraphItem> {
    Ok(GraphItem {
        id: row.get(0)?,
        title: row.get(1)?,
        status: row.get(2)?,
        campaign_role: row.get(3)?,
        campaign_revision: row.get(4)?,
        created_at: row.get(5)?,
        completed_at: row.get(6)?,
    })
}

fn dep_row(row: &Row<'_>) -> rusqlite::Result<GraphDep> {
    Ok(GraphDep {
        from_id: row.get(0)?,
        to_id: row.get(1)?,
        dep_type: row.get(2)?,
    })
}

fn execution_row(row: &Row<'_>) -> rusqlite::Result<GraphExecution> {
    Ok(GraphExecution {
        id: row.get(0)?,
        work_item_id: row.get(1)?,
        background_task_id: row.get(2)?,
        created_at: row.get(3)?,
        terminal_state: row.get(4)?,
        terminalized_at: row.get(5)?,
        task_state: row.get(6)?,
        started_at: row.get(7)?,
        completed_at: row.get(8)?,
        model_json: row.get(9)?,
        paused_at: row.get(10)?,
        paused_reason: row.get(11)?,
        terminal_reason: row.get(12)?,
        last_error: row.get(13)?,
        policy_refusal_json: row.get(14)?,
    })
}

/// The rows of one root, read from a single snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphRows {
    Consult(ConsultGraphRows),
}

impl AlfonsoCoreStore {
    /// Read everything `work.graph` needs for `id`, or `None` when no consult
    /// or campaign has that id.
    pub fn work_graph_rows(
        &self,
        id: &str,
    ) -> Result<Option<(GraphRoot, GraphRows)>, CoreStoreError> {
        self.with_read(|conn| {
            snapshot(conn, |conn| {
                let Some(root) = read_root(conn, id)? else {
                    return Ok(None);
                };
                let rows = GraphRows::Consult(read_consult_rows(conn, id)?);
                Ok(Some((root, rows)))
            })
        })
    }
}
