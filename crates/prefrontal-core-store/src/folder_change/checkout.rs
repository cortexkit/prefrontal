use rusqlite::{params, Connection};
use serde_json::Value;

use super::{FolderChange, FolderChangeBinding};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct CheckoutRepair {
    pub change_id: i64,
    pub task_id: String,
    pub path: String,
    pub git_admin_id: Option<String>,
    pub from_common: String,
    pub to_common: String,
    pub incarnation: String,
}

pub(super) fn stage(
    conn: &Connection,
    change: &FolderChange,
    binding: &FolderChangeBinding,
    task: &str,
    original: &Value,
    rewritten: &Value,
) -> rusqlite::Result<()> {
    let (Some(path), Some(previous)) = (
        rewritten["path"].as_str(),
        original["executionBinding"]["commonDir"].as_str(),
    ) else {
        return Ok(());
    };
    conn.execute("INSERT OR IGNORE INTO folder_change_checkout(change_id,task_id,checkout_path,git_admin_id,from_common,to_common,incarnation)
        VALUES(?1,?2,?3,?4,?5,?6,?7)", params![change.id, task, path, original["gitAdminId"].as_str(), previous, binding.common_dir, binding.incarnation_token])?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn folder_checkout_repair_pending(&self, task: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row("SELECT EXISTS(SELECT 1 FROM folder_change_checkout WHERE task_id=?1)
                    OR EXISTS(SELECT 1 FROM manager_task t JOIN folder_change c ON c.from_root=
                          json_extract(CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END,'$.repoRoot')
                        WHERE t.background_task_id=?1 AND (c.ended_at_ms IS NULL OR c.rewrite_cursor IS NOT NULL)
                        AND coalesce(json_extract(CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END,
                            '$.executionBinding.projectId'),t.parent_project_id,c.project_id)=c.project_id)",
                [task], |row| row.get(0))
        })
    }

    pub fn due_folder_checkout_repairs(
        &self,
        now: i64,
    ) -> Result<Vec<CheckoutRepair>, CoreStoreError> {
        self.with_read(|conn| conn.prepare_cached("SELECT change_id,task_id,checkout_path,git_admin_id,from_common,to_common,incarnation
             FROM folder_change_checkout WHERE retry_at_ms<=?1 ORDER BY retry_at_ms,change_id,task_id LIMIT 16")?
            .query_map([now], |r| Ok(CheckoutRepair { change_id: r.get(0)?, task_id: r.get(1)?, path: r.get(2)?,
                git_admin_id: r.get(3)?, from_common: r.get(4)?, to_common: r.get(5)?, incarnation: r.get(6)? }))?.collect())
    }

    pub fn finish_folder_checkout_repair(
        &self,
        id: i64,
        task: &str,
        retry_at: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            if let Some(retry_at) = retry_at {
                conn.execute("UPDATE folder_change_checkout SET retry_at_ms=?3 WHERE change_id=?1 AND task_id=?2", params![id,task,retry_at])?;
            } else {
                conn.execute("DELETE FROM folder_change_checkout WHERE change_id=?1 AND task_id=?2", params![id,task])?;
            }
            Ok(())
        })
    }
}
