use super::*;

const DAY: i64 = 86_400_000;
const BATCH: usize = 100;

#[cfg(test)]
thread_local! { static MAX_HOLD: std::cell::Cell<std::time::Duration> = const { std::cell::Cell::new(std::time::Duration::ZERO) }; }
// The most rows one writer transaction changed. Tests assert this bound,
// because it is what keeps each write short; wall-clock holds also measure
// the machine's disk and load, so they are reported, not asserted.
#[cfg(test)]
thread_local! { static MAX_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn note_rows(_rows: usize) {
    #[cfg(test)]
    MAX_ROWS.with(|max| max.set(max.get().max(_rows)));
}
#[cfg(test)]
struct WriteTimer(std::time::Instant);
#[cfg(test)]
impl Drop for WriteTimer {
    fn drop(&mut self) {
        MAX_HOLD.with(|max| max.set(max.get().max(self.0.elapsed())));
    }
}

// Discover on a reader; each short writer rechecks clocks after any concurrent send.
const EXPIRES: &str = "expired_at IS NULL AND ((resolved_at IS NOT NULL AND resolved_at<=?1-7*86400000)
    OR (resolved_at IS NULL AND updated_at<=?1-CASE WHEN delivered_severity='info' THEN 7 ELSE 30 END*86400000))";
const DELETES: &str = "expired_at IS NOT NULL AND expired_at<=?1-30*86400000
    AND (sender_kind!='system' OR (resolved_at IS NOT NULL AND resolved_at<=?1-30*86400000))";

impl AlfonsoCoreStore {
    pub fn expire_user_notices(&self, now: i64) -> Result<(), CoreStoreError> {
        self.user_notice_retention_rows(now, EXPIRES, false)
    }

    pub fn delete_expired_user_notices(&self, now: i64) -> Result<(), CoreStoreError> {
        self.user_notice_retention_rows(now, DELETES, true)?;
        self.prune_summary_push_receipts(now)?;
        for (table, predicate, cutoff) in [
            ("user_notice_mute", "until IS NOT NULL AND until<=?1", now),
            (
                "user_notice_send_charge",
                "counted_at<=?1",
                now.saturating_sub(DAY),
            ),
        ] {
            let ids = self.with_read(|conn| {
                let mut q =
                    conn.prepare(&format!("SELECT rowid FROM {table} WHERE {predicate}"))?;
                let rows = q
                    .query_map([cutoff], |r| r.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })?;
            for batch in ids.chunks(BATCH) {
                self.with_conn(|conn| {
                    #[cfg(test)]
                    let _timer = WriteTimer(std::time::Instant::now());
                    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                    let mut rows = 0;
                    for id in batch {
                        rows += tx.execute(
                            &format!("DELETE FROM {table} WHERE rowid=?2 AND {predicate}"),
                            params![cutoff, id],
                        )?;
                    }
                    note_rows(rows);
                    tx.commit()
                })?;
            }
        }
        Ok(())
    }

    fn user_notice_retention_rows(
        &self,
        now: i64,
        predicate: &str,
        delete: bool,
    ) -> Result<(), CoreStoreError> {
        let ids = self.with_read(|conn| {
            let mut q = conn.prepare(&format!("SELECT id FROM user_notice WHERE {predicate}"))?;
            let rows = q
                .query_map([now], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        let action = if delete {
            "DELETE FROM user_notice"
        } else {
            "UPDATE user_notice SET expired_at=?1"
        };
        let sql = format!("{action} WHERE id=?2 AND {predicate}");
        for batch in ids.chunks(BATCH) {
            self.with_conn(|conn| {
                #[cfg(test)]
                let _timer = WriteTimer(std::time::Instant::now());
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let mut rows = 0;
                for id in batch {
                    let changed = tx.execute(&sql, params![now, id])?;
                    if delete && changed != 0 {
                        // A single notice push is keyed `notice-{id}`; nothing
                        // reads its push rows once the notice is gone.
                        crate::ask::delete_push_records_conn(
                            &tx,
                            &format!("notice-{id}"),
                            "notice",
                        )?;
                    }
                    rows += changed;
                }
                note_rows(rows);
                tx.commit()
            })?;
        }
        Ok(())
    }

    /// Delete summary-push receipts older than the notice deletion horizon,
    /// in bounded batches. A summary push is keyed `notice-summary` for every
    /// pass, so its receipts belong to no single notice. Only recent ones are
    /// read (the attention scheduler's one-hour recovery window and summary
    /// passes kept for a day), and a receipt with a retry still due is kept.
    fn prune_summary_push_receipts(&self, now: i64) -> Result<(), CoreStoreError> {
        let cutoff = now.saturating_sub(30 * DAY);
        loop {
            let deleted = self.with_conn(|conn| {
                conn.prepare_cached(
                    "DELETE FROM ask_push_delivery WHERE rowid IN (
                       SELECT rowid FROM ask_push_delivery
                        WHERE ask_id='notice-summary' AND sent_at<=?1 AND retry_due_at IS NULL
                        LIMIT +?2)",
                )?
                .execute(params![cutoff, BATCH as i64])
            })?;
            note_rows(deleted);
            if deleted < BATCH {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_copy_retention_writes_in_bounded_batches() {
        let scratch = crate::ScratchDir::new("notice-retention-holds");
        let descriptor = crate::dev_descriptor(
            "notice-retention-holds",
            scratch.join("seed.db").to_string_lossy(),
        );
        let seed = crate::open_migrated_for_tests(&descriptor).unwrap();
        seed.with_conn(|c| c.execute_batch("BEGIN;
            WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<23999)
            INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,delivered_severity,title,created_at,updated_at,resolved_at,expired_at)
            SELECT 'agent','head-'||(x%20),'head-'||(x%20),'attention','attention','fixture',0,
                (x%30)*86400000,CASE WHEN x>=12000 THEN 20*86400000 END,CASE WHEN x>=18000 THEN 10*86400000 END FROM n;
            INSERT INTO user_notice_send_charge SELECT sender_kind,sender_id,NULL,id,'daily',0,updated_at FROM user_notice;
            INSERT INTO user_notice_mute(sender_kind,sender_id,scope,until) VALUES ('agent','head-0','sender',86400000);
            COMMIT;" )).unwrap();
        let mut expiry_max = std::time::Duration::ZERO;
        let mut deletion_max = std::time::Duration::ZERO;
        let mut rows_max = 0;
        for _ in 0..5 {
            let copy_dir = crate::ScratchDir::new("notice-retention-copy");
            let copy = copy_dir.join("store.db");
            seed.with_conn(|c| c.execute("VACUUM INTO ?1", [copy.to_string_lossy().as_ref()]))
                .unwrap();
            let descriptor = crate::dev_descriptor(&descriptor.module_id, copy.to_string_lossy());
            let store = AlfonsoCoreStore::open(&descriptor).unwrap();
            let count = |sql: &str| -> i64 {
                store
                    .with_read(|c| c.query_row(sql, [], |r| r.get(0)))
                    .unwrap()
            };
            let before = count("SELECT count(*) FROM user_notice");
            MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
            MAX_ROWS.with(|max| max.set(0));
            store.expire_user_notices(45 * DAY).unwrap();
            expiry_max = expiry_max.max(MAX_HOLD.with(|max| max.get()));
            MAX_HOLD.with(|max| max.set(std::time::Duration::ZERO));
            store.delete_expired_user_notices(45 * DAY).unwrap();
            deletion_max = deletion_max.max(MAX_HOLD.with(|max| max.get()));
            rows_max = rows_max.max(MAX_ROWS.with(|max| max.get()));
            // The passes changed thousands of rows, so a single-transaction
            // rewrite would exceed the batch bound below.
            assert!(before - count("SELECT count(*) FROM user_notice") > 10 * BATCH as i64);
        }
        eprintln!("seeded VACUUM copies (20 heads, 30 days x 20/day plus 12000 tail rows and 24000 charges), 5 runs: expiry max={expiry_max:?}; deletion max={deletion_max:?}; rows per write max={rows_max}");
        assert!(
            rows_max > 0 && rows_max <= BATCH,
            "rows per write {rows_max}"
        );
    }
}
