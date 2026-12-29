use rusqlite::Transaction;

use crate::folder_binding::{wait_for_head_folder, AwaitedFolder, HEAD_END, HEAD_PREFIX};
use crate::{AlfonsoCoreStore, CoreStoreError};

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
    while let Some(row) = rows.next()? {
        let agent: String = row.get(0)?;
        let address: Option<String> = row.get(2)?;
        let path =
            crate::agent_identity_replica::project_working_root(address.as_deref(), row.get(3)?);
        let rootless: bool = row.get(4)?;
        let project = if rootless { None } else { row.get(1)? };
        wait_for_head_folder(tx, &agent, project, path.as_deref(), now)?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn has_restored_head_folders(&self) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM module_config c WHERE key>=?1 AND key<?2
                   AND NOT EXISTS (SELECT 1 FROM folder_change_chat
                                   WHERE kind='head' AND chat_id=substr(c.key,length(?1)+1)))",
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
                    AND NOT EXISTS (SELECT 1 FROM folder_change_chat WHERE kind='head' AND chat_id=a.agent_id)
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

    pub fn restored_quick_folders(&self) -> Result<Vec<RestoredQuickFolder>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT id,project_id,folder,scope_epoch,restore_folder='own' FROM quick_sessions
                 WHERE restore_folder IS NOT NULL AND scope_live=1 AND delete_step=0
                   AND NOT EXISTS (SELECT 1 FROM folder_change_chat WHERE kind='quick' AND chat_id=quick_sessions.id)
                 ORDER BY id",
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
}
