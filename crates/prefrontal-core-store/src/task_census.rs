//! An incremental census of non-terminal tasks, with the same projection as a fresh list.
//!
//! The drains pass runs six steps in a row, and each begins from every
//! non-terminal task read in full, with its run document and overlays. Reading
//! the whole set again for each step repeats the same work while little or
//! nothing changed. A [`NonTerminalCensus`] keeps the change markers each row was
//! read under: the `manager_task_read_revision` token, which any write to the
//! task row moves, and the heartbeat and Mason report retry rows that hydration
//! lays over the row. That covers recovery and drains' entire task projection and
//! the quota scan's admission filter (task id, finalization and progress). The
//! live-set predicate is evaluated afresh. A refresh reads only those markers. It
//! re-reads in full just the rows whose markers moved and the rows that became
//! live, so every step sees what a fresh `list_non_terminal_tasks` returns.

use std::{borrow::Cow, collections::HashMap, sync::Arc};

use prefrontal_core::held_memory::{Collection, HeldBytes, Meter};
use prefrontal_core::manager::ManagerTaskRecord;

use crate::task_read::{TaskReadRevision, REVISION_COLUMNS};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Every non-terminal task, each with the markers it was read under. Passes hold the
/// tasks for as long as they run and several run at once, so a task is shared: its run
/// document alone can take a megabyte.
#[derive(Default)]
pub struct NonTerminalCensus {
    rows: Vec<(TaskReadRevision, Arc<ManagerTaskRecord>)>,
}

/// How one census read got its rows.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CensusReads {
    /// Rows read in full: new rows and rows whose task, observation or retries moved.
    pub full: usize,
    /// Rows whose heartbeat moved only its clocks or active run, updated without a read.
    pub clocks: usize,
    /// Rows taken unchanged from the previous census.
    pub reused: usize,
}

impl NonTerminalCensus {
    /// The tasks, in census order.
    pub fn tasks(&self) -> Vec<Arc<ManagerTaskRecord>> {
        self.rows.iter().map(|(_, task)| Arc::clone(task)).collect()
    }
}

impl HeldBytes for NonTerminalCensus {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        let revisions = self.rows.iter().map(|(at, _)| at.payload_capacity());
        let tasks = self.rows.iter().map(|(_, task)| task.held_bytes(meter));
        tasks.chain(revisions).sum()
    }
}

impl Collection for NonTerminalCensus {
    fn entries(&self) -> usize {
        self.rows.len()
    }
}

impl AlfonsoCoreStore {
    /// Every non-terminal task, each hydrated exactly as
    /// `ManagerTaskStore::list_non_terminal_tasks` hydrates it, in the same live-index
    /// order (creation time, then rowid). Given an earlier census, a row whose markers have
    /// not moved is taken from it, and a row whose heartbeat moved only its clocks is
    /// updated without reading the row. Markers and re-read rows come from one snapshot.
    pub fn non_terminal_census(
        &self,
        previous: Option<NonTerminalCensus>,
    ) -> Result<(NonTerminalCensus, CensusReads), CoreStoreError> {
        let mut previous: HashMap<String, (TaskReadRevision, Arc<ManagerTaskRecord>)> = previous
            .map(|census| {
                census
                    .rows
                    .into_iter()
                    .map(|row| (row.0.task_id.clone(), row))
                    .collect()
            })
            .unwrap_or_default();
        self.with_read(|c| {
            let mut statement = c.prepare_cached(&format!(
                "SELECT t.background_task_id,{REVISION_COLUMNS}
                 FROM manager_task t JOIN manager_task_read_revision r USING(background_task_id)
                 LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
                 LEFT JOIN manager_task_mason_report_retry m USING(background_task_id)
                 WHERE t.recovery_state != 'terminal'
                    AND t.task_state NOT IN ('completed','error','cancelled','interrupt')
                  ORDER BY t.time_created, t.rowid, m.run_id COLLATE BINARY"
            ))?;
            let mut markers: Vec<TaskReadRevision> = Vec::new();
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                match markers.last_mut() {
                    Some(last) if last.task_id == id => last.push_retry(row)?,
                    _ => markers.push(TaskReadRevision::from_row(row)?),
                }
            }
            let mut reads = CensusReads::default();
            let mut census: Vec<(TaskReadRevision, Option<Arc<ManagerTaskRecord>>)> =
                Vec::with_capacity(markers.len());
            for marker in markers {
                let task = match previous.remove(&marker.task_id) {
                    Some((before, task)) if before == marker => {
                        reads.reused += 1;
                        Some(task)
                    }
                    Some((before, task)) => match Arc::try_unwrap(task) {
                        Ok(task) => before.rehydrate_clocks(Cow::Owned(task), &marker),
                        // A pass still works on the earlier state of the task.
                        Err(task) => before.rehydrate_clocks(Cow::Borrowed(&task), &marker),
                    }
                    .map(|task| {
                        reads.clocks += 1;
                        Arc::new(task)
                    }),
                    None => None,
                };
                census.push((marker, task));
            }
            let stale: Vec<&str> = census
                .iter()
                .filter(|(_, task)| task.is_none())
                .map(|(marker, _)| marker.task_id.as_str())
                .collect();
            reads.full = stale.len();
            let mut fresh = read_tasks(c, &stale)?;
            let rows = census
                .into_iter()
                .filter_map(|(marker, task)| {
                    let task = task.or_else(|| fresh.remove(&marker.task_id).map(Arc::new))?;
                    Some((marker, task))
                })
                .collect();
            Ok((NonTerminalCensus { rows }, reads))
        })
    }
}

/// The named task rows, hydrated as `list_non_terminal_tasks` hydrates its rows.
fn read_tasks(
    c: &rusqlite::Connection,
    ids: &[&str],
) -> rusqlite::Result<HashMap<String, ManagerTaskRecord>> {
    let mut tasks = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(500) {
        let marks = std::iter::repeat_n("?", chunk.len())
            .collect::<Vec<_>>()
            .join(",");
        let mut statement = c.prepare(&format!(
            "SELECT * FROM manager_task WHERE background_task_id IN ({marks})"
        ))?;
        let rows = statement.query_map(
            rusqlite::params_from_iter(chunk),
            crate::manager::row_to_task_projection,
        )?;
        for row in rows {
            tasks.push(row?);
        }
    }
    Ok(crate::task_run_heartbeat::hydrate_many(c, tasks)?
        .into_iter()
        .map(|task| (task.background_task_id.clone(), task))
        .collect())
}

#[cfg(test)]
#[path = "task_census_tests.rs"]
mod tests;
