//! Local bookkeeping for plugin grants that have not been announced.

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};

use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, PartialEq, Eq)]
pub struct DeferredPluginNotice {
    pub grant_instance: String,
    pub cancelled: bool,
    pub title: Option<String>,
    pub summary: Option<String>,
}

impl AlfonsoCoreStore {
    pub fn deferred_plugin_notice(
        &self,
        agent: &str,
        package: &str,
    ) -> Result<Option<DeferredPluginNotice>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT grant_instance, state = 'cancelled', title, summary
                 FROM plugin_access_notice WHERE agent_id = ?1 AND package = ?2",
                params![agent, package],
                |row| {
                    Ok(DeferredPluginNotice {
                        grant_instance: row.get(0)?,
                        cancelled: row.get(1)?,
                        title: row.get(2)?,
                        summary: row.get(3)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn defer_plugin_notice(
        &self,
        agent: &str,
        package: &str,
        instance: &str,
        title: Option<&str>,
        summary: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO plugin_access_notice (agent_id, package, grant_instance, state, title, summary)
                 VALUES (?1, ?2, ?3, 'waiting', ?4, ?5)
                 ON CONFLICT(agent_id, package) DO UPDATE SET
                     grant_instance = excluded.grant_instance, state = excluded.state,
                     title = excluded.title, summary = excluded.summary
                 WHERE plugin_access_notice.grant_instance <> excluded.grant_instance",
                params![agent, package, instance, title, summary],
            )?;
            Ok(())
        })
    }

    /// Keep the cancelled instance so a redelivered revoke stays silent too.
    pub fn cancel_deferred_plugin_notice(
        &self,
        agent: &str,
        package: &str,
        instance: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE plugin_access_notice SET state = 'cancelled', title = NULL, summary = NULL
                 WHERE agent_id = ?1 AND package = ?2 AND grant_instance = ?3",
                params![agent, package, instance],
            )?;
            Ok(())
        })
    }

    /// Retire the deferred grant only when the inbox accepts its notice. For a
    /// tool change, recheck that the grant still owes a notice in the same write.
    pub fn insert_plugin_on_notice(
        &self,
        agent: &str,
        package: &str,
        waiting_instance: Option<&str>,
        notice: &CoreNotice,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(instance) = waiting_instance {
                let waiting = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM plugin_access_notice
                     WHERE agent_id = ?1 AND package = ?2 AND grant_instance = ?3 AND state = 'waiting')",
                    params![agent, package, instance],
                    |row| row.get::<_, bool>(0),
                )?;
                if !waiting {
                    return Ok(None);
                }
            }
            let outcome = insert_core_notice_tx(&tx, &InboxTarget::Head(agent.into()), notice, now)?;
            if matches!(outcome, CoreNoticeOutcome::Inserted { .. }) {
                tx.execute(
                    "DELETE FROM plugin_access_notice WHERE agent_id = ?1 AND package = ?2",
                    params![agent, package],
                )?;
            }
            tx.commit()?;
            Ok(Some(outcome))
        })
    }
}
