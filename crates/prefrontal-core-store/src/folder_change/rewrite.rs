mod rows;
mod seek;

use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::{board_generations, AlfonsoCoreStore, CoreStoreError};

pub(super) use self::seek::below;
use self::seek::{Key, Seek};
use super::{by_id, replace_root, FolderChange, FolderChangeOutcome};

pub(super) const START_CURSOR: &str = "{}";
const ROW_BUDGET: usize = 64;
const TIME_BUDGET: Duration = Duration::from_millis(70);

/// A registry binding and on-disk token checked by the caller, not by the store.
/// Pass the same values on every resumed step, or `None` if the destination has no binding.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct FolderChangeBinding {
    pub incarnation_token: String,
    pub common_dir: String,
    pub registration_epoch: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FolderRewriteStep {
    pub done: bool,
    pub visited: usize,
    pub left: i64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default)]
struct Cursor {
    stage: Stage,
    outer: Vec<Key>,
    campaign: Option<Child>,
    item: Option<Child>,
    pending_task: Option<String>,
    pending_evidence: Vec<String>,
    pending_questions: Option<Questions>,
}

#[derive(Deserialize, Serialize)]
struct Child {
    id: String,
    last: Vec<Key>,
}

#[derive(Deserialize, Serialize)]
struct Questions {
    task: String,
    after: Option<i64>,
    escape: bool,
}

#[derive(Default, Deserialize, Serialize)]
enum Stage {
    #[default]
    Items,
    Consults,
    Executions,
    ProjectTasks,
    Evidence,
    Cleanup,
}

#[derive(Clone, Copy)]
enum Source {
    Item,
    Consult,
    Execution,
    Task,
    Evidence,
    ParkedAsk,
    Escape,
}

impl Source {
    fn table(self) -> &'static str {
        match self {
            Self::Item => "work_items",
            Self::Consult => "consult",
            Self::Execution => "work_item_executions",
            Self::Task => "manager_task",
            Self::Evidence => "primary_session_evidence",
            Self::ParkedAsk => "policy_parked_ask",
            Self::Escape => "worker_escape_request",
        }
    }
}

const ITEMS: Seek = Seek {
    table: "work_items",
    index: "work_list_item_origin_idx",
    id: "id",
    fields: &[
        ("origin_directory", false),
        ("updated_at", true),
        ("id", false),
    ],
    filter: "1",
};
const CAMPAIGN_ITEMS: Seek = Seek {
    table: "work_items",
    index: "work_list_campaign_idx",
    id: "id",
    fields: &[("updated_at", true), ("id", false)],
    filter: "1",
};
const CONSULTS: Seek = Seek {
    table: "consult",
    index: "work_list_consult_directory_idx",
    id: "consult_id",
    fields: &[("caller_directory", false), ("consult_id", false)],
    filter: "1",
};
const EXECUTIONS: Seek = Seek {
    table: "work_item_executions",
    index: "work_list_execution_origin_idx",
    id: "id",
    fields: &[
        ("origin_directory", false),
        ("work_item_id", false),
        ("rowid", false),
    ],
    filter: "adoption_state IS NULL",
};
const ITEM_EXECUTIONS: Seek = Seek {
    table: "work_item_executions",
    index: "work_item_executions_unique",
    id: "id",
    fields: &[("background_task_id", false)],
    filter: "1",
};
const PROJECT_TASKS: Seek = Seek {
    table: "manager_task",
    index: "manager_task_parent_project_idx",
    id: "background_task_id",
    fields: &[("time_created", false), ("rowid", false)],
    filter: "1",
};
const EVIDENCE: Seek = Seek {
    table: "primary_session_evidence",
    index: "primary_session_evidence_project_activity_idx",
    id: "session_id",
    fields: &[("last_activity_ms", false), ("rowid", false)],
    filter: "1",
};

#[cfg(test)]
pub(in crate::folder_change) fn forced_index_plan_sql() -> Vec<String> {
    [
        (ITEMS, "origin_directory", true),
        (CONSULTS, "caller_directory", true),
        (EXECUTIONS, "origin_directory", true),
        (ITEM_EXECUTIONS, "work_item_id", false),
        (CAMPAIGN_ITEMS, "campaign_id", false),
        (PROJECT_TASKS, "parent_project_id", false),
        (EVIDENCE, "project_id", false),
    ]
    .into_iter()
    .flat_map(|(seek, field, subtree)| seek.plan_sql(field, subtree))
    .collect()
}

impl Cursor {
    fn next(
        &mut self,
        conn: &Connection,
        change: &FolderChange,
    ) -> rusqlite::Result<Option<(Source, String)>> {
        loop {
            if let Some(q) = &mut self.pending_questions {
                if let Some(work) = rows::next_question(conn, q)? {
                    return Ok(Some(work));
                }
                self.pending_questions = None;
            }
            if let Some(task) = self.pending_task.take() {
                return Ok(Some((Source::Task, task)));
            }
            if let Some(evidence) = self.pending_evidence.pop() {
                return Ok(Some((Source::Evidence, evidence)));
            }
            if let Some(item) = &mut self.item {
                if let Some((id, last)) =
                    ITEM_EXECUTIONS.scoped(conn, "work_item_id", &item.id, &item.last)?
                {
                    item.last = last;
                    return Ok(Some((Source::Execution, id)));
                }
                self.item = None;
            }
            if let Some(campaign) = &mut self.campaign {
                if let Some((id, last)) =
                    CAMPAIGN_ITEMS.scoped(conn, "campaign_id", &campaign.id, &campaign.last)?
                {
                    campaign.last = last;
                    return Ok(Some((Source::Item, id)));
                }
                self.campaign = None;
            }
            let (source, next) = match self.stage {
                Stage::Items => (
                    Source::Item,
                    ITEMS.subtree(conn, "origin_directory", &change.from_root, &self.outer)?,
                ),
                Stage::Consults => (
                    Source::Consult,
                    CONSULTS.subtree(conn, "caller_directory", &change.from_root, &self.outer)?,
                ),
                Stage::Executions => (
                    Source::Execution,
                    EXECUTIONS.subtree(conn, "origin_directory", &change.from_root, &self.outer)?,
                ),
                Stage::ProjectTasks => (
                    Source::Task,
                    PROJECT_TASKS.scoped(
                        conn,
                        "parent_project_id",
                        &change.project_id,
                        &self.outer,
                    )?,
                ),
                Stage::Evidence => (
                    Source::Evidence,
                    EVIDENCE.scoped(conn, "project_id", &change.project_id, &self.outer)?,
                ),
                Stage::Cleanup => return Ok(None),
            };
            if let Some((id, last)) = next {
                self.outer = last;
                return Ok(Some((source, id)));
            }
            self.outer.clear();
            self.stage = match self.stage {
                Stage::Items => Stage::Consults,
                Stage::Consults => Stage::Executions,
                Stage::Executions => Stage::ProjectTasks,
                Stage::ProjectTasks => Stage::Evidence,
                Stage::Evidence | Stage::Cleanup => Stage::Cleanup,
            };
        }
    }
}

struct Move<'a> {
    change: &'a FolderChange,
    to: &'a str,
    binding: Option<&'a FolderChangeBinding>,
}

impl Move<'_> {
    fn path(&self, value: &str) -> Option<String> {
        // If B is inside A, rows already in B (including original rows with that
        // spelling) count as moved. New work in B must never be picked up here.
        if Path::new(self.to).starts_with(&self.change.from_root)
            && Path::new(value).starts_with(self.to)
        {
            return None;
        }
        replace_root(value, &self.change.from_root, self.to)
    }

    fn matches_project(&self, project: Option<&str>) -> bool {
        project.is_none_or(|id| id == self.change.project_id || id.starts_with("pj-implicit1-"))
    }
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

impl AlfonsoCoreStore {
    /// Record the new folder, repository token and registration epoch before changing the first chat.
    pub fn begin_project_folder_follow(
        &self,
        id: i64,
        target: &str,
        binding: Option<&FolderChangeBinding>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            super::validate_root(target)?;
            let binding = binding.map(serde_json::to_string).transpose().map_err(json_error)?;
            let updated = conn.execute(
                "UPDATE folder_change SET to_root=?2,binding_json=?3 WHERE id=?1
                    AND confirmed_at_ms IS NOT NULL AND ended_at_ms IS NULL AND releasing=0 AND to_root IS NULL",
                params![id, target, binding],
            )?;
            if updated != 1 { return Err(crate::StoreRefusal::IdempotencyConflict.error()); }
            Ok(())
        })
    }

    pub fn project_folder_rewrite_binding(
        &self,
        id: i64,
    ) -> Result<Option<FolderChangeBinding>, CoreStoreError> {
        self.with_read(|conn| {
            let binding = conn
                .query_row(
                    "SELECT binding_json FROM folder_change WHERE id=?1",
                    [id],
                    |r| r.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten();
            binding
                .map(|raw| serde_json::from_str(&raw).map_err(json_error))
                .transpose()
        })
    }

    /// One writer transaction. The cursor counts inspected rows, not just changed
    /// rows, so a project with a large unrelated history cannot monopolize it.
    pub fn rewrite_project_folder_step(
        &self,
        id: i64,
        binding: Option<&FolderChangeBinding>,
        now: i64,
    ) -> Result<FolderRewriteStep, CoreStoreError> {
        self.with_conn(|conn| {
            let started = Instant::now();
            let tx = board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            let change = by_id(&tx, id)?;
            if change.outcome != Some(FolderChangeOutcome::Followed) {
                return Err(rusqlite::Error::InvalidParameterName("folder_change_not_followed".into()));
            }
            let raw: Option<String> = tx.query_row("SELECT rewrite_cursor FROM folder_change WHERE id=?1", [id], |r| r.get(0))?;
            let Some(raw) = raw else {
                return Ok(FolderRewriteStep { done: true, visited: 0, left: change.rewrite_left });
            };
            let mut cursor: Cursor = serde_json::from_str(&raw).map_err(json_error)?;
            let relocation = Move { change: &change, to: change.to_root.as_deref().ok_or(rusqlite::Error::InvalidQuery)?, binding };
            let mut visited = 0;
            let mut left = change.rewrite_left;
            let mut done = false;
            while visited < ROW_BUDGET && (visited == 0 || started.elapsed() < TIME_BUDGET) {
                let Some((source, key)) = cursor.next(&tx, &change)? else {
                    // Bound cleanup as well; only overlapping moves leave seen rows.
                    let budget = ROW_BUDGET - visited;
                    let deleted = tx.execute("DELETE FROM folder_change_rewrite_seen WHERE rowid IN
                         (SELECT rowid FROM folder_change_rewrite_seen WHERE change_id=?1 LIMIT ?2)", params![id, crate::sql_int::bind(budget)?])?;
                    done = deleted < budget;
                    break;
                };
                visited += 1;
                tx.execute_batch("SAVEPOINT folder_change_row")?;
                let result = rows::rewrite(&tx, &relocation, &mut cursor, source, &key);
                if let Err(error) = result {
                    tx.execute_batch("ROLLBACK TO folder_change_row; RELEASE folder_change_row")?;
                    // Retrying a failed transaction is different from leaving a bad row in place.
                    if !matches!(&error, rusqlite::Error::ToSqlConversionFailure(_) | rusqlite::Error::FromSqlConversionFailure(..)
                        | rusqlite::Error::InvalidColumnType(..))
                        && !matches!(&error, rusqlite::Error::SqliteFailure(code, _) if code.code == rusqlite::ErrorCode::ConstraintViolation) {
                        return Err(error);
                    }
                    left += tx.execute("INSERT OR IGNORE INTO folder_change_rewrite_skip(change_id,source,row_key) VALUES(?1,?2,?3)",
                        params![id,source.table(),key])? as i64;
                } else {
                    tx.execute_batch("RELEASE folder_change_row")?;
                }
            }
            let cursor = (!done).then(|| serde_json::to_string(&cursor)).transpose().map_err(json_error)?;
            tx.execute("UPDATE folder_change SET rewrite_cursor=?2,rewrite_left=?3 WHERE id=?1", params![id,cursor,left])?;
            tx.commit_at(now)?;
            Ok(FolderRewriteStep { done, visited, left })
        })
    }
}
