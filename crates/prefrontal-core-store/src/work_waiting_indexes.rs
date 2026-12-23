//! The review-count read's indexes, built after startup.
//!
//! The waiting statements in `work_waiting.sql` read eight small clocks and
//! states of each unfinalized task a head owns, and the newest result clock of
//! each. The task row stores those clocks after the prompt and the routing
//! JSON, and the result row stores its clock after the result text, so without
//! these indexes every count walks those overflow pages. Building either index
//! reads that same column from every row: about 1.5 s for the task index and
//! 2.8 s for the result index on a cold store the size of the live one. That is
//! too slow for store open, so a background task builds them once the store is
//! serving, and the statements name an index only after it has committed.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use rusqlite::{Connection, Transaction, TransactionBehavior};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const TASK_INDEX: &str = "manager_task_waiting_review_idx";
pub(crate) const RESULT_INDEX: &str = "manager_task_result_clock_idx";

const INDEXES: [(&str, &str); 2] = [
    (
        TASK_INDEX,
        // Every task column the count reads, for the unfinalized tasks it can match.
        "CREATE INDEX IF NOT EXISTS manager_task_waiting_review_idx ON manager_task(
           background_task_id, finalized_at, task_state, status_snapshot, session_id,
           completed_at, time_updated, started_at, time_created)
         WHERE finalized_at IS NULL",
    ),
    (
        RESULT_INDEX,
        "CREATE INDEX IF NOT EXISTS manager_task_result_clock_idx
         ON manager_task_result(background_task_id, snapshotted_at)",
    ),
];

fn index_present(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

/// Which of the indexes have committed. Each entry is read from the schema
/// once, then kept; the builder sets an entry when its index commits.
#[derive(Default)]
pub(crate) struct State {
    present: Mutex<[Option<bool>; 2]>,
}

/// The built indexes the waiting statements may name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WaitingIndexes {
    pub(crate) task: bool,
    pub(crate) result: bool,
}

impl WaitingIndexes {
    #[cfg(test)]
    pub(crate) const BOTH: Self = Self {
        task: true,
        result: true,
    };

    /// The `INDEXED BY` clause for the task row, or nothing before the build.
    /// SQLite keeps the primary-key index for an equality lookup on the task id
    /// and reads the row, so the covering index must be named.
    pub(crate) fn task_clause(self) -> String {
        clause(self.task, TASK_INDEX)
    }

    /// The `INDEXED BY` clause for the result clock, or nothing before the build.
    pub(crate) fn result_clause(self) -> String {
        clause(self.result, RESULT_INDEX)
    }
}

fn clause(built: bool, index: &str) -> String {
    if built {
        format!(" INDEXED BY {index}")
    } else {
        String::new()
    }
}

impl State {
    fn cached(&self) -> [Option<bool>; 2] {
        *self.present.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The indexes this connection can name, read from the schema when not yet known.
    pub(crate) fn indexes(&self, conn: &Connection) -> rusqlite::Result<WaitingIndexes> {
        let mut present = self.present.lock().unwrap_or_else(|e| e.into_inner());
        for (slot, (name, _)) in present.iter_mut().zip(INDEXES) {
            if slot.is_none() {
                *slot = Some(index_present(conn, name)?);
            }
        }
        Ok(WaitingIndexes {
            task: present[0] == Some(true),
            result: present[1] == Some(true),
        })
    }

    fn mark_built(&self, index: usize) {
        self.present.lock().unwrap_or_else(|e| e.into_inner())[index] = Some(true);
    }

    /// Run `read` with the indexes this connection can name. A read snapshot that
    /// began before an index committed does not have it yet even when this process
    /// already knows it was built, so on that error `read` runs again without them.
    pub(crate) fn read<T>(
        &self,
        conn: &Connection,
        read: impl Fn(WaitingIndexes) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let indexes = self.indexes(conn)?;
        match read(indexes) {
            Err(error) if indexes != WaitingIndexes::default() && missing_index(&error) => {
                read(WaitingIndexes::default())
            }
            result => result,
        }
    }
}

/// Whether `error` says a named index does not exist in this connection's snapshot.
fn missing_index(error: &rusqlite::Error) -> bool {
    error.to_string().contains("no such index")
}

impl AlfonsoCoreStore {
    /// Build the review-count indexes. Run this on a background blocking worker once
    /// the store is serving. Each build holds the store writer for its own
    /// transaction, and the writer is released between the two builds, so a build
    /// that fails or a restart keeps the index that already committed. Returns the
    /// longest build.
    pub fn prepare_waiting_review_indexes(&self) -> Result<Duration, CoreStoreError> {
        let state = &self.waiting_review_indexes;
        if state.cached() == [Some(true); 2] {
            return Ok(Duration::ZERO);
        }
        let mut longest = Duration::ZERO;
        for (index, (name, sql)) in INDEXES.into_iter().enumerate() {
            let elapsed = self.with_conn(|conn| {
                if index_present(conn, name)? {
                    return Ok(None);
                }
                let started = Instant::now();
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                tx.execute_batch(sql)?;
                tx.commit()?;
                Ok(Some(started.elapsed()))
            })?;
            state.mark_built(index);
            if let Some(elapsed) = elapsed {
                longest = longest.max(elapsed);
                tracing::info!(
                    index = name,
                    duration_seconds = elapsed.as_secs_f64(),
                    "review count index prepared; the store writer was held during the build"
                );
            }
        }
        Ok(longest)
    }
}
