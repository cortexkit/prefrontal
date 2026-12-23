use rusqlite::{params, types::FromSql, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

mod retire;
#[cfg(any(test, feature = "test-support"))]
pub use fixtures::seed_open_work;
pub use retire::{RetiredAgentCleanup, RetiredWork, RetiredWorkAction};
#[cfg(any(test, feature = "test-support"))]
mod fixtures;

const ITEM_LIMIT: i64 = 50;
const OPEN_WORK: &str = include_str!("delegated_work.sql");

pub(super) fn has_open_work(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(conn
        .prepare_cached(OPEN_WORK)?
        .query_row(params![agent, 1, false], |_| Ok(()))
        .optional()?
        .is_some())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegatedWorkKind {
    Worker,
    WorkerQuestion,
    DeliveryReview,
    Sidekick,
    Consult,
    Campaign,
    ModuleWork,
}

impl DelegatedWorkKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::WorkerQuestion => "worker_question",
            Self::DeliveryReview => "delivery_review",
            Self::Sidekick => "sidekick",
            Self::Consult => "consult",
            Self::Campaign => "campaign",
            Self::ModuleWork => "module_work",
        }
    }
}

impl FromSql for DelegatedWorkKind {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "worker" => Ok(Self::Worker),
            "worker_question" => Ok(Self::WorkerQuestion),
            "delivery_review" => Ok(Self::DeliveryReview),
            "sidekick" => Ok(Self::Sidekick),
            "consult" => Ok(Self::Consult),
            "campaign" => Ok(Self::Campaign),
            "module_work" => Ok(Self::ModuleWork),
            _ => Err(rusqlite::types::FromSqlError::Other(
                "unknown delegated work kind".into(),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegatedWorkItem {
    pub kind: DelegatedWorkKind,
    pub id: String,
    pub title: String,
    pub state: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct DelegatedWork {
    pub items: Vec<DelegatedWorkItem>,
    pub total: i64,
}

impl AlfonsoCoreStore {
    /// Read the newest unfinished delegations and the uncapped count in one snapshot.
    pub fn agent_move_delegated_work(&self, agent: &str) -> Result<DelegatedWork, CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(OPEN_WORK)?;
            let mut rows = statement.query(params![agent, ITEM_LIMIT, false])?;
            let mut work = DelegatedWork::default();
            while let Some(row) = rows.next()? {
                work.total = row.get(4)?;
                work.items.push(DelegatedWorkItem {
                    kind: row.get(0)?,
                    id: row.get(1)?,
                    title: row.get(2)?,
                    state: row.get(3)?,
                });
            }
            Ok(work)
        })
    }
}

#[cfg(test)]
mod tests;
