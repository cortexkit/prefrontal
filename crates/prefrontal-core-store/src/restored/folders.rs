use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::{session_scope, AlfonsoCoreStore, CoreStoreError};

const HEAD_PREFIX: &str = "restore_head_folder:";
const HEAD_END: &str = "restore_head_folder;";

#[derive(Debug, Deserialize, Serialize)]
struct AwaitedFolder {
    project: Option<String>,
    last_name: Option<String>,
}

#[derive(Debug)]
pub struct RestoredHeadFolder {
    pub agent: String,
    pub project: Option<String>,
    pub last_name: Option<String>,
    pub old_path: Option<String>,
}

#[derive(Debug)]
pub struct RestoredQuickFolder {
    pub id: String,
    pub project: Option<String>,
    pub folder: String,
    pub scope_epoch: u64,
    pub own: bool,
}

pub(super) fn seed_heads(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM module_config WHERE key>=?1 AND key<?2",
        [HEAD_PREFIX, HEAD_END],
    )?;
    let mut statement = tx.prepare(concat!(
        "SELECT a.agent_id,a.project_id,a.residence_address_json,b.project_root,
                COALESCE(p.rootless AND json_array_length(p.roots_json)=0,0)
         FROM agent a JOIN machine_binding m ON m.machine_id=a.residence_machine_id
         LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
         LEFT JOIN agent_placement p ON p.project_id=a.project_id
         WHERE m.binding_kind='local' AND a.terminal_reason IS NULL AND a.role IN ",
        crate::agent_registry::head_roles_sql!(),
    ))?;
    let mut rows = statement.query([])?;
    let mut put =
        tx.prepare("INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)")?;
    while let Some(row) = rows.next()? {
        let agent: String = row.get(0)?;
        let address: Option<String> = row.get(2)?;
        let path =
            crate::agent_identity_replica::project_working_root(address.as_deref(), row.get(3)?);
        let rootless: bool = row.get(4)?;
        let folder = AwaitedFolder {
            project: if rootless { None } else { row.get(1)? },
            last_name: path
                .as_deref()
                .and_then(|path| Path::new(path).file_name()?.to_str())
                .map(str::to_owned),
        };
        let value = serde_json::to_string(&folder)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        put.execute(params![format!("{HEAD_PREFIX}{agent}"), value, now])?;
    }
    Ok(())
}

pub(crate) fn forget_head_folder(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM module_config WHERE key=?1",
        [format!("{HEAD_PREFIX}{agent}")],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn has_restored_head_folders(&self) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM module_config WHERE key>=?1 AND key<?2)",
                [HEAD_PREFIX, HEAD_END],
                |row| row.get(0),
            )
        })
    }

    pub fn restored_head_waits_for_folder(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM module_config WHERE key=?1)",
                [format!("{HEAD_PREFIX}{agent}")],
                |row| row.get(0),
            )
        })
    }

    pub fn restored_head_folders(&self) -> Result<Vec<RestoredHeadFolder>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT a.agent_id,c.value_json,a.residence_address_json,b.project_root
                   FROM module_config c JOIN agent a ON a.agent_id=substr(c.key,length(?1)+1)
                   JOIN machine_binding m ON m.machine_id=a.residence_machine_id
                   LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
                  WHERE c.key>=?1 AND c.key<?2 AND m.binding_kind='local' AND a.terminal_reason IS NULL
                    AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id
                                    AND e.status IN ('held_elsewhere','archived')) ORDER BY c.key"
            )?.query_map([HEAD_PREFIX, HEAD_END], |row| {
                let folder: AwaitedFolder = serde_json::from_str(&row.get::<_, String>(1)?)
                    .map_err(|error| rusqlite::Error::FromSqlConversionFailure(1,rusqlite::types::Type::Text,Box::new(error)))?;
                let address: Option<String> = row.get(2)?;
                Ok(RestoredHeadFolder {
                    agent: row.get(0)?,
                    project: folder.project,
                    last_name: folder.last_name,
                    old_path: crate::agent_identity_replica::project_working_root(address.as_deref(), row.get(3)?),
                })
            })?.collect()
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
            // Publish the folder change and invalidate cached board reads in the same commit.
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            let key = format!("{HEAD_PREFIX}{}", head.agent);
            let current: Option<(String, Option<String>)> = tx.query_row(
                "SELECT a.residence_address_json,b.project_root FROM module_config c
                   JOIN agent a ON a.agent_id=?2 JOIN machine_binding m ON m.machine_id=a.residence_machine_id
                   LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
                  WHERE c.key=?1 AND m.binding_kind='local' AND a.terminal_reason IS NULL
                    AND NOT EXISTS (SELECT 1 FROM agent_move_freeze WHERE agent_id=a.agent_id)
                    AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id
                                    AND e.status IN ('held_elsewhere','archived'))",
                params![key, head.agent], |row| Ok((row.get(0)?,row.get(1)?)),
            ).optional()?;
            let Some((address, binding)) = current else { return Ok(false) };
            let old = crate::agent_identity_replica::project_working_root(Some(&address), binding);
            if old != head.old_path {
                return Ok(false);
            }
            if old.as_deref() != Some(path) {
                let address: String = tx.query_row("SELECT json_set(?1,'$.project_root',?2)", params![address,path], |row| row.get(0))?;
                let address = serde_json::from_str::<serde_json::Value>(&address)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                let address = prefrontal_core::rfc8785::canonical_json(&address)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                tx.execute("UPDATE agent_residence SET residence_address_json=?2,updated_at_ms=?3 WHERE agent_id=?1",
                    params![head.agent,address,now])?;
                tx.execute("UPDATE runner_head_binding SET project_root=?2,updated_at_ms=?3 WHERE agent_id=?1",
                    params![head.agent,path,now])?;
                tx.execute("UPDATE entorhinal_head_registration SET project_root=?2,registered_at_ms=NULL,retry_due_at_ms=NULL
                             WHERE agent_id=?1", params![head.agent,path])?;
                session_scope::begin_next_restored_head_epoch_tx(&tx, &head.agent, now)?;
            }
            forget_head_folder(&tx, &head.agent)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    pub fn restored_quick_folders(&self) -> Result<Vec<RestoredQuickFolder>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT id,project_id,folder,scope_epoch,restore_folder='own' FROM quick_sessions
                 WHERE restore_folder IS NOT NULL AND scope_live=1 AND delete_step=0 ORDER BY id",
            )?
            .query_map([], |row| {
                Ok(RestoredQuickFolder {
                    id: row.get(0)?,
                    project: row.get(1)?,
                    folder: row.get(2)?,
                    scope_epoch: crate::sql_int::get(row, 3)?,
                    own: row.get(4)?,
                })
            })?
            .collect()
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
            let changed = tx.execute(
                "UPDATE quick_sessions SET scope_epoch=scope_epoch+1,folder=?4,own_folder=?5,restore_folder=NULL,
                   project_id=CASE WHEN ?5 THEN NULL ELSE project_id END
                 WHERE id=?1 AND scope_epoch=?2 AND folder=?3 AND restore_folder IS NOT NULL AND scope_live=1 AND delete_step=0",
                params![session.id,crate::sql_int::bind(session.scope_epoch)?,session.folder,path,session.own],
            )? == 1;
            let version = changed.then(|| crate::quick_sessions::next_version(&tx)).transpose()?;
            tx.commit()?;
            Ok(version)
        })
    }
}
