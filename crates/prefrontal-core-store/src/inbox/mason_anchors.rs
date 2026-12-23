use super::delivery_retention::index_present;
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Transaction, TransactionBehavior};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const INDEX: &str = "inbox_worker_mason_anchor_seq";

pub struct MasonAnchorAttempt {
    pub sequence: i64,
    pub send_id: String,
    pub session: Option<String>,
}

/// Share the candidate predicate between the projection's due gate and the
/// actual repair. The index puts the sequence ahead of the other filters so
/// advancing the cursor doesn't visit old attempts or read their bodies.
pub(crate) fn candidates_sql(indexed: bool, task: &str, start: &str, after: &str) -> String {
    let index = if indexed {
        " INDEXED BY inbox_worker_mason_anchor_seq"
    } else {
        ""
    };
    format!(
        "FROM inbox_attempt a{index}
         WHERE a.target_kind='worker' AND a.adapter='broca' AND a.sending_at_ms IS NOT NULL
         AND a.target_id={task} AND a.mason_anchor_seq>{after}
         AND a.created_at_ms>={start} AND a.sending_at_ms>={start}
         AND (a.phase<>'settled' OR EXISTS(SELECT 1 FROM inbox_attempt_member m
             JOIN inbox_item i ON i.item_id=m.item_id
             WHERE m.attempt_id=a.attempt_id AND m.kept=1 AND i.attempt_id=a.attempt_id
             AND i.state IN ('landed','unconfirmed','in_flight')))"
    )
}

impl AlfonsoCoreStore {
    pub(crate) fn mason_anchor_index_ready(&self) -> bool {
        self.mason_anchor_index_built.load(Ordering::Acquire)
    }

    pub fn prepare_mason_anchor_index(&self) -> Result<Duration, CoreStoreError> {
        if self.mason_anchor_index_ready() {
            return Ok(Duration::ZERO);
        }
        let elapsed = self.with_inbox_writer("prepare_mason_anchor_index", |conn| {
            if index_present(conn, INDEX)? {
                return Ok(Duration::ZERO);
            }
            let started = Instant::now();
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS inbox_worker_mason_anchor_seq
                 ON inbox_attempt(target_id,mason_anchor_seq,created_at_ms,sending_at_ms,phase,attempt_id)
                 WHERE target_kind='worker' AND adapter='broca' AND sending_at_ms IS NOT NULL",
            )?;
            tx.commit()?;
            Ok(started.elapsed())
        })?;
        self.mason_anchor_index_built.store(true, Ordering::Release);
        if !elapsed.is_zero() {
            tracing::info!(
                index = INDEX,
                duration_seconds = elapsed.as_secs_f64(),
                "inbox anchor index prepared; the store writer was held during the build"
            );
        }
        Ok(elapsed)
    }

    pub fn inbox_mason_anchor_attempts(
        &self,
        task: &str,
        start: i64,
        after: i64,
    ) -> Result<Vec<MasonAnchorAttempt>, CoreStoreError> {
        let from = candidates_sql(self.mason_anchor_index_ready(), "?1", "?2", "?3");
        self.with_read(|conn| {
            conn.prepare(&format!(
                "SELECT a.mason_anchor_seq,a.send_id,
                    CASE WHEN json_type(a.address_json,'$.session')='text'
                         THEN json_extract(a.address_json,'$.session') END
                 {from} ORDER BY a.mason_anchor_seq,a.created_at_ms"
            ))?
            .query_map(params![task, start, after], |row| {
                Ok(MasonAnchorAttempt {
                    sequence: row.get(0)?,
                    send_id: row.get(1)?,
                    session: row.get(2)?,
                })
            })?
            .collect()
        })
    }
}
