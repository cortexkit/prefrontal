//! What a store does once it knows that it is an older copy of itself. `from` is the store's
//! own time and `to` the time until which a newer copy was in use: what happened in between is
//! missing here, while every other program goes on from now.

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Transaction, TransactionBehavior};

use crate::{
    awaited_work::delivery::head_target,
    inbox::{self, InboxContext, InboxTarget},
    local_time::local_time,
    user_notice::{system::SystemNoticePrefix, UserNoticeContent, UserNoticeSender},
    AlfonsoCoreStore, CoreStoreError,
};

pub(crate) const INBOX_FAMILY: &str = "records_set_back";
const NAMES_SHOWN: usize = 3;

/// File one message under `key`. A target that takes no messages any more doesn't wait for a
/// result either, so its refusal is no failure.
fn tell(
    tx: &Transaction<'_>,
    target: &InboxTarget,
    key: String,
    text: String,
    now: i64,
) -> rusqlite::Result<()> {
    let filed = inbox::item::insert_tx(
        tx,
        &InboxContext::core(INBOX_FAMILY, Attention::Wake),
        target,
        &Notice::new(key, Content::text(text), Attention::Wake),
        &[],
        now,
    )?;
    if let Err(refusal) = filed {
        tracing::warn!(
            ?target,
            ?refusal,
            "nobody was told that a result may be missing"
        );
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Tell the owner of every result that is still open, although it was asked for before
    /// `to`. Call this after the late results were read once: the provider may have dropped a
    /// result that the newer copy of this store already confirmed, and then no read brings it.
    ///
    /// The calls and the work stay open, because one that really still runs can end later. The
    /// work only stops holding its worker.
    pub fn report_results_missing_since(
        &self,
        from: i64,
        to: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let calls = tx
                .prepare(
                    "SELECT id,tool,json_extract(context_json,'$.facts.agentProjectId'),
                        (SELECT s.task_id FROM session_scope s
                          WHERE s.scope_ref=relay_record.scope_ref AND s.kind='worker')
                     FROM relay_record WHERE open=1 AND outcome='held' AND created_at<?1
                     ORDER BY created_at,id",
                )?
                .query_map([to], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect::<rusqlite::Result<Vec<(String, String, Option<String>, Option<String>)>>>(
                )?;
            for (id, tool, agent, task) in calls {
                let Some(target) = agent
                    .map(InboxTarget::Head)
                    .or(task.map(InboxTarget::Worker))
                else {
                    continue;
                };
                tell(
                    &tx,
                    &target,
                    format!("records-set-back:{from}:call:{id}"),
                    format!("The result of your call {tool} may have arrived while CortexKit's records were set back, and it's gone. Look whether it took effect before you call it again."),
                    now,
                )?;
            }
            // Our own work is recovered with the runs that do it, which are in this store too.
            let work = tx
                .prepare(
                    "UPDATE awaited_work SET result_dropped_at_ms=?2
                     WHERE state='open' AND module_id<>?3 AND opened_at_ms<?1
                       AND result_dropped_at_ms IS NULL
                     RETURNING module_id,work_key,owner_kind,owner_id,label",
                )?
                .query_map(params![to, now, prefrontal_core::MODULE_ID], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<(String, String, String, String, String)>>>()?;
            for (module, key, owner_kind, owner, label) in work {
                let target = if owner_kind == "worker" {
                    Some(InboxTarget::Worker(owner))
                } else {
                    head_target(&tx, &owner)?
                };
                let Some(target) = target else {
                    continue;
                };
                tell(
                    &tx,
                    &target,
                    format!("records-set-back:{from}:work:{module}:{key}"),
                    format!("{module} may have finished \"{label}\" while CortexKit's records were set back. Look at its result there before you wait for it or start it again."),
                    now,
                )?;
            }
            tx.commit()
        })
    }

    /// The Fonsos that Fonsos and Projects says live on this computer, but whose chat this
    /// store doesn't know, as ID and name.
    pub fn fonsos_here_without_chat(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(concat!(
                "SELECT a.agent_id,a.name FROM agent a JOIN entorhinal_residence e USING(agent_id)
                 WHERE e.status='held_here' AND a.terminal_reason IS NULL
                   AND a.residence_address_json IS NULL AND a.role IN ",
                crate::agent_registry::head_roles_sql!(),
                " ORDER BY a.created_at_ms,a.agent_id"
            ))?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    /// Tell the person once that this store is an older copy. `without_chat` names the Fonsos
    /// that joined after it was made.
    pub fn send_set_back_notice(
        &self,
        from: i64,
        to: i64,
        without_chat: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let mut body = format!(
            "An update was undone, or a backup was put back. What happened between {} and {} is missing in them: messages may be lost or arrive twice, finished work may look open, and questions that you answered are open again.",
            local_time(from, now),
            local_time(to, now),
        );
        if let Some(names) = names(without_chat) {
            body.push_str(&format!(
                " {names} joined after that time, and can't answer now: retire them and hire them again."
            ));
        }
        let key = SystemNoticePrefix::SetBack.key(&from.to_string());
        self.send_user_notice(
            &UserNoticeSender {
                kind: "system",
                id: "system",
                subject_agent_id: None,
            },
            Some(&key),
            || {
                Ok(UserNoticeContent {
                    title: "CortexKit's records were set back".into(),
                    body: Some(body),
                    severity: "attention".into(),
                    key: Some(key.clone()),
                    attachments: None,
                })
            },
            || now,
        )?
        .map(|_| ())
        .map_err(|refusal| CoreStoreError::new(refusal.to_string()))
    }
}

/// At most three names, then how many more there are.
fn names(all: &[String]) -> Option<String> {
    let shown = &all[..all.len().min(NAMES_SHOWN)];
    let (last, before) = shown.split_last()?;
    Some(if all.len() > shown.len() {
        format!("{} and {} more", shown.join(", "), all.len() - shown.len())
    } else if before.is_empty() {
        last.clone()
    } else {
        format!("{} and {last}", before.join(", "))
    })
}

#[cfg(test)]
mod tests;
