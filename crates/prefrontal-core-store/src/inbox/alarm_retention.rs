use std::time::{Duration, Instant};

use rusqlite::params;

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

const KEEP_ALARM_SEQUENCES: i64 = 4096;
const DELETE_BATCH: i64 = 512;

impl AlfonsoCoreStore {
    /// Keep a recent diagnostic tail; no delivery or dedupe state reads these alarms.
    pub fn prune_inbox_alarms(&self) -> Result<usize, CoreStoreError> {
        self.prune_inbox_alarms_bounded(KEEP_ALARM_SEQUENCES, DELETE_BATCH, WRITE_BUDGET)
    }

    fn prune_inbox_alarms_bounded(
        &self,
        keep: i64,
        batch: i64,
        budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        let candidates: Vec<i64> = self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT alarm_seq FROM inbox_alarm
                 WHERE alarm_seq <= (SELECT max(alarm_seq) FROM inbox_alarm) - ?1
                 ORDER BY alarm_seq LIMIT +?2",
            )?
            .query_map(params![keep, batch], |row| row.get(0))?
            .collect()
        })?;
        if candidates.is_empty() {
            return Ok(0);
        }
        self.with_inbox_writer("prune_alarms", |conn| {
            let deadline = Instant::now() + budget;
            let tx = conn.unchecked_transaction()?;
            let cutoff: Option<i64> = tx
                .prepare_cached("SELECT max(alarm_seq) - ?1 FROM inbox_alarm")?
                .query_row([keep], |row| row.get(0))?;
            let (changed, _) = {
                let mut delete = tx.prepare_cached(
                    "DELETE FROM inbox_alarm WHERE alarm_seq=?1 AND alarm_seq<=?2",
                )?;
                apply_prefix(&candidates, deadline, |id| {
                    delete.execute(params![id, cutoff])
                })?
            };
            tx.commit()?;
            Ok(changed)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_alarm_prune_deletes_bounded_old_batches_and_preserves_the_tail() {
        let scratch = crate::ScratchDir::new("inbox-alarm-retention");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-alarm-retention",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO inbox_alarm(kind,created_at_ms) VALUES
                ('old',1),('old',2),('old',3),('old',4),('undeliverable',5),('stale_receipt',6),('recent',7)"
        )).unwrap();
        for (expected, budget) in [
            (2, Duration::from_secs(60)),
            (1, Duration::ZERO),
            (1, Duration::ZERO),
        ] {
            assert_eq!(
                store.prune_inbox_alarms_bounded(3, 2, budget).unwrap(),
                expected
            );
        }
        let writers_before = store.writer_access_call_count();
        assert_eq!(
            store
                .prune_inbox_alarms_bounded(3, 2, WRITE_BUDGET)
                .unwrap(),
            0
        );
        assert_eq!(store.writer_access_call_count(), writers_before);
        let remaining = store
            .with_read(|conn| {
                conn.prepare("SELECT kind FROM inbox_alarm ORDER BY alarm_seq")?
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(remaining, ["undeliverable", "stale_receipt", "recent"]);
    }
}
