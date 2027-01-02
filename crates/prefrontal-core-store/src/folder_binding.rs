use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::restored::{RestoredHeadFolder, RestoredQuickFolder};
use crate::{session_scope, AlfonsoCoreStore, CoreStoreError};

pub(crate) const HEAD_PREFIX: &str = "restore_head_folder:";
pub(crate) const HEAD_END: &str = "restore_head_folder;";

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct AwaitedFolder {
    pub project: Option<String>,
    pub last_name: Option<String>,
}

/// The last name in a folder's path, which another computer with another system may have written.
pub fn last_folder_name(path: &str) -> Option<&str> {
    let windows = path.starts_with(r"\\") || path.as_bytes().get(1) == Some(&b':');
    path.rsplit(|c| c == '/' || windows && c == '\\')
        .find(|name| !name.is_empty())
}

pub(crate) fn wait_for_head_folder(
    conn: &Connection,
    agent: &str,
    project: Option<String>,
    path: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let value = serde_json::to_string(&AwaitedFolder {
        project,
        last_name: path.and_then(last_folder_name).map(str::to_owned),
    })
    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    conn.execute(
        "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)",
        params![format!("{HEAD_PREFIX}{agent}"), value, now],
    )?;
    Ok(())
}

pub(crate) fn forget_head_folder(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM module_config WHERE key=?1",
        [format!("{HEAD_PREFIX}{agent}")],
    )?;
    Ok(())
}

pub(crate) fn bind_head_folder(
    conn: &Connection,
    agent: &str,
    old_path: Option<&str>,
    path: &str,
    relocation: Option<i64>,
    now: i64,
) -> rusqlite::Result<bool> {
    let key = format!("{HEAD_PREFIX}{agent}");
    let current: Option<(String, Option<String>)> = conn.query_row(
        "SELECT a.residence_address_json,b.project_root FROM module_config c
           JOIN agent a ON a.agent_id=?2 JOIN machine_binding m ON m.machine_id=a.residence_machine_id
           LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
          WHERE c.key=?1 AND m.binding_kind='local' AND a.terminal_reason IS NULL
            AND NOT EXISTS (SELECT 1 FROM agent_move_freeze WHERE agent_id=a.agent_id)
            AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id
                            AND e.status IN ('held_elsewhere','archived'))
            AND (SELECT change_id FROM folder_change_chat WHERE kind='head' AND chat_id=?2) IS ?3",
        params![key, agent, relocation], |row| Ok((row.get(0)?,row.get(1)?)),
    ).optional()?;
    let Some((address, binding)) = current else {
        return Ok(false);
    };
    let old = crate::agent_identity_replica::project_working_root(Some(&address), binding);
    if old.as_deref() != old_path {
        return Ok(false);
    }
    if old.as_deref() != Some(path) {
        let address: String = conn.query_row(
            "SELECT json_set(?1,'$.project_root',?2)",
            params![address, path],
            |row| row.get(0),
        )?;
        let address = serde_json::from_str::<serde_json::Value>(&address)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let address = prefrontal_core::rfc8785::canonical_json(&address)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        conn.execute("UPDATE agent_residence SET residence_address_json=?2,updated_at_ms=?3 WHERE agent_id=?1",
            params![agent,address,now])?;
        conn.execute(
            "UPDATE runner_head_binding SET project_root=?2,updated_at_ms=?3 WHERE agent_id=?1",
            params![agent, path, now],
        )?;
        conn.execute("UPDATE entorhinal_head_registration SET project_root=?2,registered_at_ms=NULL,retry_due_at_ms=NULL
                      WHERE agent_id=?1", params![agent,path])?;
    }
    if relocation.is_none() {
        // An import that hasn't recorded its runner binding uses the staged
        // copy for plan composition and approval. Change its folder and revision
        // without changing the session or the request keys sent to other modules.
        conn.execute(
            "UPDATE import_run_row SET binding_json=json_set(binding_json,'$.project_root',?2), revision=revision+1
              WHERE agent_id=?1 AND recorded_plan_identity IS NULL AND binding_json IS NOT NULL
                AND state IN ('pending','running','failed')
                AND (state<>'failed' OR json_extract(failure_json,'$.retryable')=1)
                AND json_extract(binding_json,'$.project_root') IS NOT ?2",
            params![agent, path],
        )?;
    }
    // At release the path is unchanged, but the held epoch published no folder.
    if relocation.is_some() || old.as_deref() != Some(path) {
        session_scope::begin_next_restored_head_epoch_tx(conn, agent, now)?;
    }
    forget_head_folder(conn, agent)?;
    Ok(true)
}

pub(crate) fn bind_quick_folder(
    conn: &Connection,
    session: &RestoredQuickFolder,
    path: &str,
    relocation: Option<i64>,
) -> rusqlite::Result<Option<i64>> {
    let changed = conn.execute(
        "UPDATE quick_sessions SET scope_epoch=CASE WHEN ?5 AND ?6 IS NULL
             THEN COALESCE(restore_epoch,scope_epoch+1) ELSE scope_epoch+1 END,
           restore_epoch=NULL,folder=?4,own_folder=?5,restore_folder=NULL,
           project_id=CASE WHEN ?5 THEN NULL ELSE project_id END
         WHERE id=?1 AND scope_epoch=?2 AND folder=?3 AND restore_folder IS NOT NULL AND scope_live=1 AND delete_step=0
           AND (SELECT change_id FROM folder_change_chat WHERE kind='quick' AND chat_id=?1) IS ?6",
        params![session.id,crate::sql_int::bind(session.scope_epoch)?,session.folder,path,session.own,relocation],
    )? == 1;
    changed
        .then(|| crate::quick_sessions::next_version(conn))
        .transpose()
}

impl AlfonsoCoreStore {
    /// Reserve the next epoch before creating an owned workspace. A caller
    /// that finds an occupied path can advance past it without binding to it.
    pub fn reserve_restored_quick_epoch(
        &self,
        session: &RestoredQuickFolder,
        after: u64,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE quick_sessions
                    SET restore_epoch=MAX(COALESCE(restore_epoch,0), scope_epoch+1, ?4+1)
                  WHERE id=?1 AND scope_epoch=?2 AND folder=?3 AND restore_folder IS NOT NULL
                    AND scope_live=1 AND delete_step=0
                    AND NOT EXISTS (SELECT 1 FROM folder_change_chat WHERE kind='quick' AND chat_id=?1)
                  RETURNING restore_epoch",
                params![session.id, crate::sql_int::bind(session.scope_epoch)?, session.folder, crate::sql_int::bind(after)?],
                |row| crate::sql_int::get(row, 0),
            ).optional()
        })
    }

    /// Keep the reference that the runner already owns. The daemon fixes the
    /// workdir for each epoch, so it must see the new path only at a higher one.
    pub fn bind_restored_head_folder(
        &self,
        head: &RestoredHeadFolder,
        path: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let changed =
                bind_head_folder(&tx, &head.agent, head.old_path.as_deref(), path, None, now)?;
            if changed {
                tx.commit_at(now)?;
            }
            Ok(changed)
        })
    }

    /// A session with a folder of its own belongs to no project from then on.
    pub fn bind_restored_quick_folder(
        &self,
        session: &RestoredQuickFolder,
        path: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::quick_sessions::transaction(conn)?;
            let version = bind_quick_folder(&tx, session, path, None)?;
            tx.commit()?;
            Ok(version)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::last_folder_name;

    #[test]
    fn a_folder_keeps_its_last_name_on_every_system() {
        for (path, name) in [
            ("/work/orchardfold", Some("orchardfold")),
            ("/work/orchardfold/", Some("orchardfold")),
            (r"C:\work\orchardfold", Some("orchardfold")),
            (r"\\server\share\orchardfold\", Some("orchardfold")),
            (r"/work/odd\name", Some(r"odd\name")),
            ("/", None),
        ] {
            assert_eq!(last_folder_name(path), name, "{path}");
        }
    }
}
