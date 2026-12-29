//! Durable holds and bounded relocation of a project's local folders.

mod activity;
#[cfg(test)]
mod census;
mod chats;
mod checkout;
mod rewrite;
#[cfg(test)]
mod tests;

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};

use crate::{board_generations, AlfonsoCoreStore, CoreStoreError, StoreRefusal};
pub use chats::{FolderChangeChat, FolderChangeChatKind, HeldQuickScope};
pub use checkout::CheckoutRepair;
pub use rewrite::{FolderChangeBinding, FolderRewriteStep};

#[cfg(test)]
pub(crate) fn forced_index_plan_sql() -> Vec<String> {
    rewrite::forced_index_plan_sql()
}

const HOLD_MS: i64 = 60_000;
const SELECT: &str = "SELECT id,project_id,from_root,to_root,request_key,held_at_ms,held_until_ms,
                            ended_at_ms,outcome,chat_count,rewrite_cursor IS NOT NULL,rewrite_left,releasing,
                            confirmed_at_ms,refusal_json,release_reason,publication_done
                       FROM folder_change";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderChange {
    pub id: i64,
    pub project_id: String,
    pub from_root: String,
    pub to_root: Option<String>,
    pub request_key: String,
    pub held_at_ms: i64,
    pub held_until_ms: i64,
    pub confirmed_at_ms: Option<i64>,
    pub refusal: Option<serde_json::Value>,
    pub release_reason: Option<String>,
    pub publication_done: bool,
    pub ended_at_ms: Option<i64>,
    pub outcome: Option<FolderChangeOutcome>,
    pub chat_count: i64,
    pub rewriting: bool,
    pub rewrite_left: i64,
    pub releasing: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderChangeOutcome {
    Followed,
    Released,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldProjectFolder {
    Held(FolderChange),
    StillRewriting { id: i64 },
    WorkRunning { count: usize },
    ChatsMoving { chats: Vec<FolderChangeChat> },
    ChatsChanged,
}

fn decode(row: &Row<'_>) -> rusqlite::Result<FolderChange> {
    let outcome = match row.get::<_, Option<String>>(8)?.as_deref() {
        Some("followed") => Some(FolderChangeOutcome::Followed),
        Some("released") => Some(FolderChangeOutcome::Released),
        _ => None,
    };
    Ok(FolderChange {
        id: row.get(0)?,
        project_id: row.get(1)?,
        from_root: row.get(2)?,
        to_root: row.get(3)?,
        request_key: row.get(4)?,
        held_at_ms: row.get(5)?,
        held_until_ms: row.get(6)?,
        ended_at_ms: row.get(7)?,
        outcome,
        chat_count: row.get(9)?,
        rewriting: row.get(10)?,
        rewrite_left: row.get(11)?,
        releasing: row.get(12)?,
        confirmed_at_ms: row.get(13)?,
        refusal: row
            .get::<_, Option<String>>(14)?
            .map(|raw| serde_json::from_str(&raw))
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    14,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?,
        release_reason: row.get(15)?,
        publication_done: row.get(16)?,
    })
}

fn by_id(conn: &Connection, id: i64) -> rusqlite::Result<FolderChange> {
    conn.query_row(&format!("{SELECT} WHERE id=?1"), [id], decode)
}

fn by_request(
    conn: &Connection,
    project: &str,
    root: &str,
    request_key: &str,
) -> rusqlite::Result<Option<FolderChange>> {
    let id = conn
        .query_row(
            "SELECT change_id FROM folder_change_request WHERE request_key=?1",
            [request_key],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = id else { return Ok(None) };
    let change = by_id(conn, id)?;
    if change.project_id != project || change.from_root != root {
        return Err(StoreRefusal::IdempotencyConflict.error());
    }
    Ok(Some(change))
}

fn replace_root(path: &str, from: &str, to: &str) -> Option<String> {
    let tail = Path::new(path).strip_prefix(from).ok()?;
    if tail.as_os_str().is_empty() {
        return Some(to.to_owned());
    }
    Path::new(to).join(tail).into_os_string().into_string().ok()
}

fn validate_root(path: &str) -> rusqlite::Result<()> {
    let path = Path::new(path);
    if path.is_absolute()
        && !path
            .components()
            .any(|part| part == std::path::Component::ParentDir)
    {
        return Ok(());
    }
    Err(rusqlite::Error::InvalidParameterName(
        "folder_change_invalid_root".into(),
    ))
}

impl AlfonsoCoreStore {
    pub fn folder_change(&self, id: i64) -> Result<Option<FolderChange>, CoreStoreError> {
        self.with_read(|conn| by_id(conn, id).optional())
    }

    pub fn folder_change_for_request(
        &self,
        project: &str,
        root: &str,
        request_key: &str,
    ) -> Result<Option<FolderChange>, CoreStoreError> {
        self.with_read(|conn| by_request(conn, project, root, request_key))
    }

    /// Holds or completed chat changes with work still to rewrite, for restart.
    pub fn pending_folder_changes(&self) -> Result<Vec<FolderChange>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(&format!(
                "{SELECT} WHERE ended_at_ms IS NULL OR rewrite_cursor IS NOT NULL OR publication_done=0 ORDER BY id"
            ))?
            .query_map([], decode)?
            .collect()
        })
    }

    pub fn folder_change_published(&self, id: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            tx.execute("UPDATE folder_change SET publication_done=1 WHERE id=?1 AND ended_at_ms IS NOT NULL", [id])?;
            tx.execute("DELETE FROM folder_change_plan_refresh WHERE change_id=?1", [id])?;
            tx.commit()
        })
    }

    pub fn folder_change_plans_due(&self, id: i64) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| conn.prepare_cached("SELECT agent_id FROM folder_change_plan_refresh WHERE change_id=?1 ORDER BY agent_id")?
            .query_map([id], |r| r.get(0))?.collect())
    }

    /// Admission reads the live holds, not historical relocations at this path.
    pub fn project_folder_is_held(
        &self,
        project: &str,
        path: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| activity::folder_is_held(conn, Some(project), path))
    }

    pub fn hold_project_folder(
        &self,
        project: &str,
        root: &str,
        request_key: &str,
        now: i64,
    ) -> Result<HoldProjectFolder, CoreStoreError> {
        self.hold_project_folder_with_chats(project, root, request_key, now, None)
    }

    pub fn hold_project_folder_with_chats(
        &self,
        project: &str,
        root: &str,
        request_key: &str,
        now: i64,
        checked: Option<&[FolderChangeChat]>,
    ) -> Result<HoldProjectFolder, CoreStoreError> {
        self.with_conn(|conn| {
            validate_root(root)?;
            let tx = board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            if let Some(change) = by_request(&tx, project, root, request_key)? {
                return Ok(HoldProjectFolder::Held(change));
            }
            let open = tx.query_row(
                &format!("{SELECT} WHERE project_id=?1 AND from_root=?2 AND ended_at_ms IS NULL"),
                params![project,root], decode,
            ).optional()?;
            let change = if let Some(open) = open {
                open
            } else {
                let pending = tx.query_row(
                    "SELECT id FROM folder_change WHERE project_id=?1 AND ended_at_ms IS NULL
                     UNION SELECT id FROM folder_change WHERE project_id=?1
                       AND (rewrite_cursor IS NOT NULL OR (to_root IS NOT NULL AND ended_at_ms IS NULL))
                     UNION SELECT c.id FROM folder_change_checkout x JOIN folder_change c ON c.id=x.change_id
                       WHERE c.project_id=?1 ORDER BY id LIMIT 1",
                    [project], |r| r.get(0),
                ).optional()?;
                if let Some(id) = pending {
                    return Ok(HoldProjectFolder::StillRewriting { id });
                }
                let count = activity::active_work(&tx, project, root)?;
                if count > 0 {
                    return Ok(HoldProjectFolder::WorkRunning { count });
                }
                let moving = chats::moving(&tx, project, root)?;
                if !moving.is_empty() {
                    return Ok(HoldProjectFolder::ChatsMoving { chats: moving });
                }
                if let Some(checked) = checked {
                    let current = chats::candidates(&tx, project, root)?;
                    if !checked.iter().eq(current.iter().map(|(chat, _)| chat)) {
                        return Ok(HoldProjectFolder::ChatsChanged);
                    }
                }
                tx.execute(
                    "INSERT INTO folder_change(project_id,from_root,request_key,held_at_ms,held_until_ms)
                          VALUES(?1,?2,?3,?4,?5)",
                    params![project,root,request_key,now,now.saturating_add(HOLD_MS)],
                )?;
                let id = tx.last_insert_rowid();
                let count = chats::hold(&tx, id, project, root, now)?;
                tx.execute("UPDATE folder_change SET chat_count=?2 WHERE id=?1", params![id,crate::sql_int::bind(count)?])?;
                by_id(&tx, id)?
            };
            tx.execute("INSERT INTO folder_change_request(request_key,change_id) VALUES(?1,?2)", params![request_key,change.id])?;
            tx.commit_at(now)?;
            Ok(HoldProjectFolder::Held(change))
        })
    }

    /// Begin the caller's commit window after each runner has accepted the scope without a working folder.
    pub fn confirm_project_folder(
        &self,
        id: i64,
        now: i64,
    ) -> Result<FolderChange, CoreStoreError> {
        self.with_conn(|conn| {
            let tx =
                board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            let change = by_id(&tx, id)?;
            if change.refusal.is_some() || change.releasing || change.ended_at_ms.is_some() {
                return Err(StoreRefusal::IdempotencyConflict.error());
            }
            if change.confirmed_at_ms.is_some() {
                return Ok(change);
            }
            tx.execute(
                "UPDATE folder_change SET confirmed_at_ms=?2,held_until_ms=?3 WHERE id=?1",
                params![id, now, now.saturating_add(HOLD_MS)],
            )?;
            let change = by_id(&tx, id)?;
            tx.commit_at(now)?;
            Ok(change)
        })
    }

    pub fn follow_project_folder(
        &self,
        id: i64,
        to_root: &str,
        now: i64,
    ) -> Result<FolderChange, CoreStoreError> {
        let change = self.folder_change(id)?.ok_or_else(|| {
            CoreStoreError::with_kind(
                "folder_change_not_found".into(),
                crate::CoreStoreErrorKind::NotFound,
            )
        })?;
        self.end_folder_change(
            id,
            (Path::new(&change.from_root) != Path::new(to_root)).then_some(to_root),
            now,
            None,
            None,
        )
    }

    pub fn release_project_folder(
        &self,
        id: i64,
        now: i64,
    ) -> Result<FolderChange, CoreStoreError> {
        self.end_folder_change(id, None, now, None, None)
    }

    pub fn expire_project_folder(&self, id: i64, now: i64) -> Result<FolderChange, CoreStoreError> {
        self.end_folder_change(id, None, now, None, Some("hold_expired"))
    }

    /// Save a refusal before removing the chat membership needed to explain it.
    pub fn refuse_project_folder(
        &self,
        id: i64,
        now: i64,
        refusal: &serde_json::Value,
    ) -> Result<FolderChange, CoreStoreError> {
        self.end_folder_change(id, None, now, Some(refusal), Some("hold_taken_back"))
    }

    fn end_folder_change(
        &self,
        id: i64,
        target: Option<&str>,
        now: i64,
        refusal: Option<&serde_json::Value>,
        release_reason: Option<&str>,
    ) -> Result<FolderChange, CoreStoreError> {
        let outcome = if target.is_some() {
            "followed"
        } else {
            "released"
        };
        loop {
            let done = self.with_conn(|conn| {
                let tx = board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
                let change = by_id(&tx, id)?;
                if let Some(path) = target {
                    validate_root(path)?;
                }
                if (change.releasing && target.is_some()) || (change.to_root.is_some() && change.to_root.as_deref() != target) {
                    return Err(StoreRefusal::IdempotencyConflict.error());
                }
                if change.outcome.is_some() {
                    return Ok(Some(change));
                }
                // Record the decision with the first chat, so either direction is safe to retry.
                if change.to_root.is_none() && !change.releasing {
                    let refusal = refusal.map(serde_json::Value::to_string);
                    tx.execute("UPDATE folder_change SET to_root=?2,releasing=?3,refusal_json=?4,release_reason=?5 WHERE id=?1", params![id,target,target.is_none(),refusal,release_reason])?;
                }
                if chats::end_one(&tx, &change, target, now)? {
                    tx.commit_at(now)?;
                    return Ok(None);
                }
                let cursor = target.map(|_| rewrite::START_CURSOR);
                tx.execute("UPDATE folder_change SET ended_at_ms=?2,outcome=?3,rewrite_cursor=?4 WHERE id=?1",
                           params![id,now,outcome,cursor])?;
                let change = by_id(&tx, id)?;
                tx.commit_at(now)?;
                Ok(Some(change))
            })?;
            if let Some(change) = done {
                return Ok(change);
            }
        }
    }
}

pub(crate) use activity::{admit_agent, admit_folder};
