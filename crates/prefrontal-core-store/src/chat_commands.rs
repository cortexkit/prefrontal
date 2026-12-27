use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct Receipt {
    pub body: String,
    pub target: Option<String>,
    pub reply: Option<String>,
}

pub struct Reservation<'a> {
    pub subject: &'a str,
    pub request_id: &'a str,
    pub body: &'a str,
    pub args_digest: &'a str,
    pub principal: &'a str,
    pub target: Option<&'a str>,
    pub now: i64,
}

impl AlfonsoCoreStore {
    pub fn chat_command_receipt(
        &self,
        subject: &str,
        id: &str,
    ) -> Result<Option<Receipt>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT body,target,reply FROM chat_command_receipt WHERE subject=?1 AND request_id=?2",
                params![subject, id],
                |row| Ok(Receipt { body: row.get(0)?, target: row.get(1)?, reply: row.get(2)? }),
            ).optional()
        })
    }

    /// The full validated body (including the relayed caller) and the daemon's
    /// principal are the audit record. Reserve before making any change.
    pub fn reserve_chat_command(&self, run: Reservation<'_>) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT INTO chat_command_receipt (subject,request_id,body,args_digest,principal,target,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(subject,request_id) DO NOTHING",
                params![run.subject, run.request_id, run.body, run.args_digest, run.principal, run.target, run.now],
            )? == 1)
        })
    }

    pub fn finish_chat_command(
        &self,
        subject: &str,
        id: &str,
        reply: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let rows = conn.execute(
                "UPDATE chat_command_receipt SET reply=?3,created_at=?4
                 WHERE subject=?1 AND request_id=?2 AND reply IS NULL",
                params![subject, id, reply, now],
            )?;
            if rows == 1 {
                Ok(())
            } else {
                Err(rusqlite::Error::QueryReturnedNoRows)
            }
        })
    }

    pub fn chat_command_head(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<Option<(String, i64)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(&format!(
                "SELECT a.agent_id,a.residence_epoch FROM agent a
                  LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id
                    AND b.harness=a.residence_harness AND b.native_session=?3
                  LEFT JOIN entorhinal_head_registration r ON r.agent_id=a.agent_id
                    AND r.harness=a.residence_harness AND r.native_session=?3
                    AND r.residence_epoch=a.residence_epoch AND r.may_have_registered=1
                 WHERE a.terminal_reason IS NULL AND a.residence_state='live'
                   AND a.role IN {} AND a.residence_harness=?2
                   AND json_extract(a.residence_address_json,'$.session')=?3
                   AND EXISTS (SELECT 1 FROM machine_binding m
                               WHERE m.machine_id=a.residence_machine_id AND m.binding_kind='local')
                   AND ?1=COALESCE(b.runner_module, NULLIF(r.runner,''), CASE WHEN ?2='broca' THEN 'broca' END)
                 LIMIT 2",
                crate::agent_registry::fonso_roles_sql!()
            ))?;
            let mut rows = query.query(params![runner, harness, session])?;
            let Some(first) = rows.next()? else { return Ok(None) };
            let head: (String, i64) = (first.get(0)?, first.get(1)?);
            if rows.next()?.is_some() || crate::entorhinal_residence::not_held_here(conn, &head.0)? {
                return Ok(None);
            }
            Ok(Some(head))
        })
    }

    pub fn chat_command_quick_session(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<Option<crate::quick_sessions::StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(&format!(
                "{} WHERE runner=?1 AND harness=?2 AND session=?3 AND opened=1
                          AND scope_live=1 AND delete_step=0 LIMIT 2",
                crate::quick_sessions::SELECT
            ))?;
            let mut rows = query.query(params![runner, harness, session])?;
            let Some(first) = rows.next()? else {
                return Ok(None);
            };
            let chat = crate::quick_sessions::decode(first)?;
            Ok(if rows.next()?.is_none() {
                Some(chat)
            } else {
                None
            })
        })
    }

    pub fn count_chat_command_workers(&self, session: &str) -> Result<u64, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT count(*) FROM manager_task INDEXED BY manager_task_nodark_live_children_idx
              WHERE parent_session_id=?1 AND recovery_state!='terminal'
                AND (task_state IS NULL OR task_state NOT IN ('completed','error','cancelled','interrupt'))",
            [session], |row| Ok(row.get::<_, i64>(0)? as u64),
        ))
    }

    pub fn count_chat_command_consults(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<(u64, u64), CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT count(*) FILTER (WHERE consult_kind='verdict'),
                    count(*) FILTER (WHERE consult_kind!='verdict')
               FROM consult WHERE caller_session=?1 AND (COALESCE(caller_harness,'')='' OR caller_harness=?2)
                AND consult_role!='partition_child' AND phase NOT IN ('done','superseded','failed','cancelled','parked')",
            params![session, harness], |row| Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64)),
        ))
    }

    pub fn prune_chat_command_receipts(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(24 * 60 * 60 * 1000);
        let due = self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM chat_command_receipt WHERE created_at<?1)",
                [cutoff],
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !due {
            return Ok(0);
        }
        self.with_conn(|conn| conn.execute(
            "DELETE FROM chat_command_receipt WHERE rowid IN
             (SELECT rowid FROM chat_command_receipt WHERE created_at<?1 ORDER BY created_at LIMIT 256)",
            [cutoff],
        ))
    }
}
