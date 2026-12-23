use prefrontal_core::MODULE_ID;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};

use crate::{change_feed::ChangeSubscription, AlfonsoCoreStore, CoreStoreError};

/// A module's latest committed open or sync sequence when its route probe is issued.
pub struct AwaitedWorkProbe {
    module_id: String,
    through_seq: i64,
}

impl AlfonsoCoreStore {
    pub fn subscribe_awaited_work_probe_changes(&self) -> ChangeSubscription {
        self.change_feed()
            .subscribe(Some(&["awaited_work_instance"]))
    }

    pub fn awaited_work_modules_to_probe(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT module_id FROM awaited_work WHERE state = 'open' AND module_id <> ?1
                 ORDER BY module_id",
            )?;
            let rows = stmt.query_map([MODULE_ID], |row| row.get(0))?;
            rows.collect()
        })
    }

    pub fn awaited_work_probe(
        &self,
        module_id: &str,
    ) -> Result<Option<AwaitedWorkProbe>, CoreStoreError> {
        if module_id == MODULE_ID {
            return Ok(None);
        }
        self.with_read(|conn| {
            conn.query_row(
                "SELECT COALESCE((SELECT change_seq FROM awaited_work_instance WHERE module_id = ?1), 0)
                 WHERE EXISTS (SELECT 1 FROM awaited_work WHERE state = 'open' AND module_id = ?1)",
                [module_id],
                |row| Ok(AwaitedWorkProbe { module_id: module_id.to_owned(), through_seq: row.get(0)? }),
            ).optional()
        })
    }

    /// Queue one result for each still-open item the verdict covers. Return true
    /// if any open item needs a new verdict, even if the entire probe was stale.
    pub fn apply_awaited_work_gone(
        &self,
        probe: AwaitedWorkProbe,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute(
                 "UPDATE awaited_work SET state = 'lost', ended_at_ms = ?3, summary = ?4,
                     card_id = NULL,
                    progress_text = NULL, progress_notice_record_writer = NULL,
                    progress_notice_record_id = NULL
                 WHERE module_id = ?1 AND state = 'open' AND opened_seq <= ?2
                   AND NOT EXISTS (SELECT 1 FROM awaited_work_instance
                        WHERE module_id = ?1 AND last_sync_seq > ?2)",
                params![probe.module_id, probe.through_seq, now,
                    "The module that was doing this work is gone, so no result will come. Start the work again if you still need it."],
            )?;
            let remaining = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM awaited_work WHERE state = 'open' AND module_id = ?1)",
                [&probe.module_id],
                |row| row.get(0),
            )?;
            tx.commit()?;
            Ok(remaining)
        })
    }
}
