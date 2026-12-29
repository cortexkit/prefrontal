use super::*;

const DAY: i64 = 86_400_000;
const BATCH: usize = 100;

// The most rows one writer transaction changed: this bound is what keeps each
// write short.
#[cfg(test)]
thread_local! { static MAX_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn note_rows(_rows: usize) {
    #[cfg(test)]
    MAX_ROWS.with(|max| max.set(max.get().max(_rows)));
}
// Discover on a reader; each short writer rechecks clocks after any concurrent send.
const EXPIRES: &str = "expired_at IS NULL AND
    (CASE WHEN resolved_at IS NOT NULL THEN resolved_at+7*86400000
          ELSE updated_at+CASE WHEN delivered_severity='info' THEN 7 ELSE 30 END*86400000 END)<=?1";
const DELETES: &str = "expired_at IS NOT NULL AND expired_at<=?1-30*86400000
    AND (sender_kind!='system' OR resolved_at IS NOT NULL)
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
    fn notice_retention_seeks_both_candidate_ranges_without_statistics() {
        let conn = crate::baseline::test_connection();
        conn.execute_batch(include_str!("../../migrations/951_user_notice_push.sql"))
            .unwrap();
        for (predicate, index, range) in [
            (EXPIRES, "user_notice_expiry_due", "<expr><?"),
            (
                DELETES,
                "user_notice_expired",
                "expired_at>? AND expired_at<?",
            ),
        ] {
            let plan = conn
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN SELECT id FROM user_notice WHERE {predicate}"
                ))
                .unwrap()
                .query_map([45 * DAY], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(
                plan.iter().any(|line| line
                    .contains(&format!("SEARCH user_notice USING INDEX {index}"))
                    && line.contains(range)),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn retention_writes_in_bounded_batches() {
        let scratch = crate::ScratchDir::new("notice-retention-holds");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "notice-retention-holds",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        // Half of the notices are resolved, and a quarter expired long ago.
        store.with_conn(|c| c.execute_batch("BEGIN;
            WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<4799)
            INSERT INTO user_notice(sender_kind,sender_id,subject_agent_id,requested_severity,delivered_severity,title,created_at,updated_at,resolved_at,expired_at)
            SELECT 'agent','head-'||(x%20),'head-'||(x%20),'attention','attention','fixture',0,
                (x%30)*86400000,CASE WHEN x>=2400 THEN 20*86400000 END,CASE WHEN x>=3600 THEN 10*86400000 END FROM n;
            INSERT INTO user_notice_send_charge SELECT sender_kind,sender_id,NULL,id,'daily',0,updated_at FROM user_notice;
            INSERT INTO user_notice_mute(sender_kind,sender_id,scope,until) VALUES ('agent','head-0','sender',86400000);
            COMMIT;" )).unwrap();
        let count = |sql: &str| -> i64 {
            store
                .with_read(|c| c.query_row(sql, [], |r| r.get(0)))
                .unwrap()
        };
        let open = "SELECT count(*) FROM user_notice WHERE expired_at IS NULL";
        for pass in ["expire", "delete"] {
            let table = if pass == "expire" {
                open
            } else {
                "SELECT count(*) FROM user_notice"
            };
            let before = count(table);
            MAX_ROWS.with(|max| max.set(0));
            if pass == "expire" {
                store.expire_user_notices(45 * DAY).unwrap();
            } else {
                store.delete_expired_user_notices(45 * DAY).unwrap();
            }
            // Each pass changed many batches of rows, so one that writes them
            // all in a single transaction breaks the bound.
            let changed = before - count(table);
            assert!(changed > 10 * BATCH as i64, "{pass}: {changed}");
            let rows = MAX_ROWS.with(|max| max.get());
            assert!(rows > 0 && rows <= BATCH, "{pass}: {rows} rows in a write");
        }
    }
}
