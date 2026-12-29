//! Durable holds and bounded relocation of a project's local folders.

#[cfg(test)]
mod census;
mod chats;
mod rewrite;
#[cfg(test)]
mod tests;

use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};

use crate::{board_generations, AlfonsoCoreStore, CoreStoreError, StoreRefusal};
pub use chats::{FolderChangeChat, FolderChangeChatKind, HeldQuickScope};
pub use rewrite::{FolderChangeBinding, FolderRewriteStep};

const HOLD_MS: i64 = 60_000;
const SELECT: &str = "SELECT id,project_id,from_root,to_root,request_key,held_at_ms,held_until_ms,
                            ended_at_ms,outcome,chat_count,rewrite_cursor IS NOT NULL,rewrite_left,releasing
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
    })
}

fn by_id(conn: &Connection, id: i64) -> rusqlite::Result<FolderChange> {
    conn.query_row(&format!("{SELECT} WHERE id=?1"), [id], decode)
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

    /// Holds or completed chat changes with work still to rewrite, for restart.
    pub fn pending_folder_changes(&self) -> Result<Vec<FolderChange>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(&format!(
                "{SELECT} WHERE ended_at_ms IS NULL OR rewrite_cursor IS NOT NULL ORDER BY id"
            ))?
            .query_map([], decode)?
            .collect()
        })
    }

    /// Admission reads the live holds, not historical relocations at this path.
    pub fn project_folder_is_held(
        &self,
        project: &str,
        path: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT from_root FROM folder_change
                WHERE project_id=?1 AND ended_at_ms IS NULL",
            )?;
            let mut rows = query.query([project])?;
            while let Some(row) = rows.next()? {
                if Path::new(path).starts_with(row.get::<_, String>(0)?) {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    pub fn hold_project_folder(
        &self,
        project: &str,
        root: &str,
        request_key: &str,
        now: i64,
    ) -> Result<HoldProjectFolder, CoreStoreError> {
        self.with_conn(|conn| {
            validate_root(root)?;
            let tx = board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            let existing = tx.query_row(
                "SELECT change_id FROM folder_change_request WHERE request_key=?1",
                [request_key], |r| r.get(0),
            ).optional()?;
            if let Some(id) = existing {
                let change = by_id(&tx, id)?;
                if change.project_id != project || change.from_root != root {
                    return Err(StoreRefusal::IdempotencyConflict.error());
                }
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
                    "SELECT id FROM folder_change WHERE project_id=?1
                       AND (rewrite_cursor IS NOT NULL OR (to_root IS NOT NULL AND ended_at_ms IS NULL))
                       ORDER BY id LIMIT 1",
                    [project], |r| r.get(0),
                ).optional()?;
                if let Some(id) = pending {
                    return Ok(HoldProjectFolder::StillRewriting { id });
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
        )
    }

    pub fn release_project_folder(
        &self,
        id: i64,
        now: i64,
    ) -> Result<FolderChange, CoreStoreError> {
        self.end_folder_change(id, None, now)
    }

    fn end_folder_change(
        &self,
        id: i64,
        target: Option<&str>,
        now: i64,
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
                    tx.execute("UPDATE folder_change SET to_root=?2,releasing=?3 WHERE id=?1", params![id,target,target.is_none()])?;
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
