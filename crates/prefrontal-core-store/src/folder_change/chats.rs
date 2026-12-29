use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Row};

use crate::folder_binding::{self, HEAD_PREFIX};
use crate::{session_scope, sql_int, AlfonsoCoreStore, CoreStoreError};

use super::{replace_root, FolderChange};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderChangeChatKind {
    Head,
    Quick,
}

impl FolderChangeChatKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Quick => "quick",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderChangeChat {
    pub kind: FolderChangeChatKind,
    pub id: String,
    pub old_path: String,
    /// Detect a runner switch that left the agent and project path unchanged.
    pub observed_epoch: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldQuickScope {
    pub scope: String,
    pub scope_epoch: u64,
    pub project_id: Option<String>,
    pub runner: String,
}

const MEMBERS: &str = "SELECT kind,chat_id,old_path,scope_epoch FROM folder_change_chat
                        WHERE change_id=?1 ORDER BY kind,chat_id";

fn member(row: &Row<'_>) -> rusqlite::Result<FolderChangeChat> {
    let kind = if row.get::<_, String>(0)? == "head" {
        FolderChangeChatKind::Head
    } else {
        FolderChangeChatKind::Quick
    };
    Ok(FolderChangeChat {
        kind,
        id: row.get(1)?,
        old_path: row.get(2)?,
        observed_epoch: row.get(3)?,
    })
}

impl AlfonsoCoreStore {
    /// Candidates for the read-only check. The hold selects again under the writer.
    pub fn project_folder_chats(
        &self,
        project: &str,
        root: &str,
    ) -> Result<Vec<FolderChangeChat>, CoreStoreError> {
        self.with_read(|conn| {
            candidates(conn, project, root)
                .map(|items| items.into_iter().map(|(chat, _)| chat).collect())
        })
    }

    pub fn folder_change_chats(&self, id: i64) -> Result<Vec<FolderChangeChat>, CoreStoreError> {
        self.with_read(|conn| conn.prepare(MEMBERS)?.query_map([id], member)?.collect())
    }

    /// Read restore and relocation waits in the same snapshot. A relocation
    /// shouldn't turn into an approval refusal while it is being released.
    pub fn head_folder_wait(&self, agent: &str) -> Result<(bool, bool), CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM module_config WHERE key=?1),
            EXISTS(SELECT 1 FROM folder_change_chat WHERE kind='head' AND chat_id=?2)",
                params![format!("{HEAD_PREFIX}{agent}"), agent],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
    }

    pub fn project_folder_moving_chats(
        &self,
        project: &str,
        root: &str,
    ) -> Result<Vec<FolderChangeChat>, CoreStoreError> {
        self.with_read(|conn| moving(conn, project, root))
    }

    /// Publish these live epochs with no workdir, not as removed scopes.
    pub fn folder_change_quick_scopes(&self) -> Result<Vec<HeldQuickScope>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT q.scope,q.scope_epoch,q.project_id,q.runner FROM folder_change_chat c
                            JOIN quick_sessions q ON q.id=c.chat_id WHERE c.kind='quick'
                            AND q.restore_folder IS NOT NULL AND q.scope_live=1 AND q.delete_step=0
                            ORDER BY q.scope",
            )?
            .query_map([], |row| {
                Ok(HeldQuickScope {
                    scope: row.get(0)?,
                    scope_epoch: sql_int::get(row, 1)?,
                    project_id: row.get(2)?,
                    runner: row.get(3)?,
                })
            })?
            .collect()
        })
    }
}

pub(super) fn moving(
    conn: &Connection,
    project: &str,
    root: &str,
) -> rusqlite::Result<Vec<FolderChangeChat>> {
    let mut blocked = Vec::new();
    let mut query = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1)
        OR EXISTS(SELECT 1 FROM runner_head_harness_switch WHERE agent_id=?1 AND phase='open')",
    )?;
    for (chat, _) in candidates(conn, project, root)? {
        if chat.kind == FolderChangeChatKind::Head
            && query.query_row([&chat.id], |r| r.get::<_, bool>(0))?
        {
            blocked.push(chat);
        }
    }
    Ok(blocked)
}

pub(super) fn candidates(
    conn: &Connection,
    project: &str,
    root: &str,
) -> rusqlite::Result<Vec<(FolderChangeChat, Option<i64>)>> {
    let mut result = Vec::new();
    let mut head_query = conn.prepare(concat!(
        "SELECT a.agent_id,a.residence_address_json,b.project_root,s.scope_epoch FROM agent a
           JOIN machine_binding m ON m.machine_id=a.residence_machine_id
           LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
           LEFT JOIN session_scope s ON s.agent_id=a.agent_id AND s.removed_at IS NULL
          WHERE a.project_id=?1 AND m.binding_kind='local' AND a.terminal_reason IS NULL
            AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id
                            AND e.status IN ('held_elsewhere','archived'))
            AND NOT EXISTS (SELECT 1 FROM module_config c WHERE c.key=?2 || a.agent_id)
            AND a.role IN ",
        crate::agent_registry::head_roles_sql!(),
        " ORDER BY a.agent_id",
    ))?;
    let mut heads = head_query.query(params![project, HEAD_PREFIX])?;
    while let Some(row) = heads.next()? {
        let address: Option<String> = row.get(1)?;
        if let Some(old_path) =
            crate::agent_identity_replica::project_working_root(address.as_deref(), row.get(2)?)
                .filter(|path| Path::new(path).starts_with(root))
        {
            result.push((
                FolderChangeChat {
                    kind: FolderChangeChatKind::Head,
                    id: row.get(0)?,
                    old_path,
                    observed_epoch: row.get(3)?,
                },
                None,
            ));
        }
    }
    let mut quick_query = conn.prepare(
        "SELECT id,folder,scope_epoch FROM quick_sessions WHERE project_id=?1
          AND scope_live=1 AND delete_step=0 AND restore_folder IS NULL AND own_folder=0 ORDER BY id",
    )?;
    let mut quick = quick_query.query([project])?;
    while let Some(row) = quick.next()? {
        let old_path: String = row.get(1)?;
        if Path::new(&old_path).starts_with(root) {
            result.push((
                FolderChangeChat {
                    kind: FolderChangeChatKind::Quick,
                    id: row.get(0)?,
                    old_path,
                    observed_epoch: Some(row.get(2)?),
                },
                Some(row.get(2)?),
            ));
        }
    }
    Ok(result)
}

pub(super) fn hold(
    conn: &Connection,
    change: i64,
    project: &str,
    root: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let chats = candidates(conn, project, root)?;
    let mut quick_changed = false;
    for (chat, epoch) in &chats {
        let held_epoch = if let Some(epoch) = epoch {
            quick_changed = true;
            Some(conn.query_row(
                "UPDATE quick_sessions SET scope_epoch=scope_epoch+1,restore_folder='project'
                   WHERE id=?1 AND scope_epoch=?2 RETURNING scope_epoch",
                params![chat.id, epoch],
                |row| row.get::<_, i64>(0),
            )?)
        } else {
            folder_binding::wait_for_head_folder(
                conn,
                &chat.id,
                Some(project.to_owned()),
                Some(&chat.old_path),
                now,
            )?;
            session_scope::begin_next_restored_head_epoch_tx(conn, &chat.id, now)?;
            None
        };
        conn.execute("INSERT INTO folder_change_chat(kind,chat_id,change_id,old_path,scope_epoch) VALUES(?1,?2,?3,?4,?5)",
            params![chat.kind.as_str(),chat.id,change,chat.old_path,held_epoch])?;
    }
    if quick_changed {
        crate::quick_sessions::next_version(conn)?;
    }
    Ok(chats.len())
}

pub(super) fn end_one(
    conn: &Connection,
    change: &FolderChange,
    target: Option<&str>,
    now: i64,
) -> rusqlite::Result<bool> {
    let item = conn
        .query_row(&format!("{MEMBERS} LIMIT 1"), [change.id], |r| {
            Ok((member(r)?, sql_int::get_optional(r, 3)?))
        })
        .optional()?;
    let Some((chat, epoch)) = item else {
        return Ok(false);
    };
    let path = if let Some(target) = target {
        replace_root(&chat.old_path, &change.from_root, target).ok_or_else(|| {
            rusqlite::Error::InvalidParameterName("folder_change_chat_path_changed".into())
        })?
    } else {
        chat.old_path.clone()
    };
    if let Some(scope_epoch) = epoch {
        let session = crate::restored::RestoredQuickFolder {
            id: chat.id.clone(),
            project: Some(change.project_id.clone()),
            folder: chat.old_path,
            scope_epoch,
            own: false,
        };
        if folder_binding::bind_quick_folder(conn, &session, &path, Some(change.id))?.is_none()
            && conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM quick_sessions WHERE id=?1
                  AND scope_live=1 AND delete_step=0 AND restore_folder IS NOT NULL)",
                [&chat.id],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "folder_change_chat_changed".into(),
            ));
        }
    } else if !folder_binding::bind_head_folder(
        conn,
        &chat.id,
        Some(&chat.old_path),
        &path,
        Some(change.id),
        now,
    )? {
        let still_local: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent a JOIN machine_binding m ON m.machine_id=a.residence_machine_id
               JOIN module_config c ON c.key=?2 || a.agent_id
              WHERE a.agent_id=?1 AND m.binding_kind='local' AND a.terminal_reason IS NULL
                AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id
                                AND e.status IN ('held_elsewhere','archived')))",
            params![chat.id, HEAD_PREFIX], |r| r.get(0),
        )?;
        if still_local {
            return Err(rusqlite::Error::InvalidParameterName(
                "folder_change_chat_changed".into(),
            ));
        }
        folder_binding::forget_head_folder(conn, &chat.id)?;
    }
    conn.execute(
        "DELETE FROM folder_change_chat WHERE kind=?1 AND chat_id=?2 AND change_id=?3",
        params![chat.kind.as_str(), chat.id, change.id],
    )?;
    if target.is_some() && chat.kind == FolderChangeChatKind::Head {
        // A message handed over before the move is still open in the same chat. Its answer is
        // only taken from the address it was sent to, so that address moves along.
        for open in [
            "target_kind='head' AND target_id=?1 AND phase='sending'",
            "attempt_id IN (SELECT attempt_id FROM inbox_item
                             WHERE target_kind='head' AND target_id=?1 AND state='unconfirmed')",
        ] {
            conn.execute(
                &format!(
                    "UPDATE inbox_attempt SET address_json=json_set(address_json,'$.project_root',?2)
                      WHERE {open} AND json_type(address_json,'$.project_root') IS NOT NULL"
                ),
                params![chat.id, path],
            )?;
        }
        conn.execute(
            "INSERT INTO folder_change_plan_refresh(change_id,agent_id) VALUES(?1,?2)",
            params![change.id, chat.id],
        )?;
    }
    Ok(true)
}
