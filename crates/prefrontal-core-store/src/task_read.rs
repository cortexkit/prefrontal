//! Revision-validated full-task snapshots for attached worker readers.

use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::{store::ManagerStoreResult, ManagerTaskRecord};
use rusqlite::OptionalExtension;
use std::{borrow::Cow, sync::LazyLock};

#[cfg(feature = "test-support")]
thread_local! {
    static FULL_BY_SESSION_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PARENT_WAIT_FIELD_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub fn full_by_session_reads_on_this_thread() -> usize {
    FULL_BY_SESSION_READS.get()
}

#[cfg(feature = "test-support")]
pub fn parent_wait_field_reads_on_this_thread() -> usize {
    PARENT_WAIT_FIELD_READS.get()
}

type RetryRevision = (
    String,
    i64,
    i64,
    Option<i64>,
    i64,
    Option<i64>,
    Option<i64>,
    Option<String>,
    i64,
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskReadRevision {
    pub task_id: String,
    token: Vec<u8>,
    heartbeat: Option<crate::task_run_heartbeat::TaskRunHeartbeat>,
    retries: Vec<RetryRevision>,
}

/// The change markers [`TaskReadRevision`] holds, as columns to select after the task id
/// from `manager_task t` joined with `manager_task_read_revision r`,
/// `manager_task_run_heartbeat h` and `manager_task_mason_report_retry m`. A task with
/// several retry rows gives one row each, ordered by `m.run_id COLLATE BINARY`.
macro_rules! revision_columns {
    ($observations:literal) => {
        concat!(
            "r.revision,h.background_task_id,h.active_run_id,h.active_at,h.last_active_status_at,
     h.time_updated,h.last_control_event_at,h.model_content_run_id,h.last_model_content_at,
     ",
            $observations,
            ",m.run_id,m.started_at,m.last_attempt_at,m.first_failure_at,
     m.failures,m.fallback_at,m.nudged_at,m.failure_reason,m.time_updated"
        )
    };
}
pub(crate) const REVISION_COLUMNS: &str = revision_columns!("h.run_observation_json");

impl TaskReadRevision {
    /// The revision from a task's first marker row: the task id in column 0, then
    /// [`REVISION_COLUMNS`].
    pub(crate) fn from_row(first: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let mut revision = Self {
            task_id: first.get(0)?,
            token: first.get(1)?,
            heartbeat: first
                .get::<_, Option<String>>(2)?
                .map(|_| {
                    Ok::<_, rusqlite::Error>(crate::task_run_heartbeat::TaskRunHeartbeat {
                        active_run_id: first.get(3)?,
                        active_at: first.get(4)?,
                        last_active_status_at: first.get(5)?,
                        time_updated: first.get(6)?,
                        last_control_event_at: first.get(7)?,
                        model_content_run_id: first.get(8)?,
                        last_model_content_at: first.get(9)?,
                        run_observation_json: first.get(10)?,
                    })
                })
                .transpose()?,
            retries: Vec::new(),
        };
        revision.push_retry(first)?;
        Ok(revision)
    }

    /// Add the retry row that a marker row of the same task carries.
    pub(crate) fn push_retry(&mut self, row: &rusqlite::Row<'_>) -> rusqlite::Result<()> {
        if let Some(run) = row.get::<_, Option<String>>(11)? {
            self.retries.push((
                run,
                row.get(12)?,
                row.get(13)?,
                row.get(14)?,
                row.get(15)?,
                row.get(16)?,
                row.get(17)?,
                row.get(18)?,
                row.get(19)?,
            ));
        }
        Ok(())
    }

    /// `task`, hydrated under `self`, hydrated again under `now` without reading the task
    /// row or its run document, when only the heartbeat's clocks or active-run pair
    /// moved between the two. `None` when anything else changed.
    pub(crate) fn rehydrate_clocks(
        &self,
        task: Cow<'_, ManagerTaskRecord>,
        now: &Self,
    ) -> Option<ManagerTaskRecord> {
        if self.task_id != now.task_id || self.token != now.token || self.retries != now.retries {
            return None;
        }
        let (Some(was), Some(beat)) = (&self.heartbeat, &now.heartbeat) else {
            return None;
        };
        crate::task_run_heartbeat::rehydrate_clocks(task, was, beat)
    }

    pub(crate) fn with_written_overlay(
        &self,
        task: &ManagerTaskRecord,
        mut now: Self,
        observations: String,
        activity: Option<i64>,
        control: Option<i64>,
    ) -> Option<TaskReadSnapshot> {
        if self.task_id != now.task_id || self.token != now.token || self.retries != now.retries {
            return None;
        }
        let beat = now.heartbeat.as_mut()?;
        if beat.last_active_status_at != activity || beat.last_control_event_at != control {
            return None;
        }
        beat.run_observation_json = Some(observations);
        let task = crate::task_run_heartbeat::rehydrate_written_overlay(
            task,
            self.heartbeat.as_ref(),
            beat,
        )?;
        Some(TaskReadSnapshot {
            revision: now,
            task,
        })
    }
}

impl TaskReadRevision {
    pub fn run_observation_json(&self) -> Option<&str> {
        self.heartbeat.as_ref()?.run_observation_json.as_deref()
    }

    pub fn heartbeat_updated_at(&self) -> Option<i64> {
        self.heartbeat
            .as_ref()
            .map(|heartbeat| heartbeat.time_updated)
    }

    pub fn payload_capacity(&self) -> usize {
        self.task_id.capacity()
            + self.token.capacity()
            + self.heartbeat.as_ref().map_or(0, |heartbeat| {
                [
                    &heartbeat.active_run_id,
                    &heartbeat.model_content_run_id,
                    &heartbeat.run_observation_json,
                ]
                .into_iter()
                .filter_map(Option::as_ref)
                .map(String::capacity)
                .sum::<usize>()
            })
            + self.retries.capacity() * std::mem::size_of::<RetryRevision>()
            + self
                .retries
                .iter()
                .map(|retry| retry.0.capacity() + retry.7.as_ref().map_or(0, String::capacity))
                .sum::<usize>()
    }
}

#[derive(Clone, Copy)]
pub enum TaskReadKey<'a> {
    Id(&'a str),
    Session(&'a str),
}

impl<'a> TaskReadKey<'a> {
    pub(crate) fn revision_sql(self) -> &'static str {
        // Build the two fixed texts once. Keep the plus on the bound key so
        // SQLite cannot expire the plan when rusqlite clears the bindings.
        match self {
            Self::Id(_) => &REVISION_SQL[0],
            Self::Session(_) => &REVISION_SQL[1],
        }
    }

    fn value(self) -> &'a str {
        match self {
            Self::Id(value) | Self::Session(value) => value,
        }
    }
}

pub(crate) static REVISION_SQL: LazyLock<[String; 3]> = LazyLock::new(|| {
    [
        ("background_task_id", REVISION_COLUMNS),
        ("session_id", REVISION_COLUMNS),
        ("background_task_id", revision_columns!("NULL")),
    ]
    .map(|(column, columns)| {
                format!(
                    "WITH task AS (SELECT t.background_task_id FROM manager_task t WHERE t.{column}=+?1 LIMIT 1)
                     SELECT t.background_task_id,{columns}
                     FROM task t JOIN manager_task_read_revision r USING(background_task_id)
                     LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
                     LEFT JOIN manager_task_mason_report_retry m USING(background_task_id)
                     ORDER BY m.run_id COLLATE BINARY"
                )
            })
});

/// A task read in full. Its run document is text with the hydration overlays already
/// patched in, the same text `get_task` returns; a reader that needs the run's fields
/// decodes that text straight into its own type, which costs less than building a
/// `serde_json::Value` of the whole run and converting that.
pub struct TaskReadSnapshot {
    pub revision: TaskReadRevision,
    pub task: ManagerTaskRecord,
}

pub enum TaskRead {
    Missing,
    Unchanged,
    Changed(Box<TaskReadSnapshot>),
    /// Only the heartbeat's clocks or active-run pair moved since the previous read: the
    /// task row, its retry rows and the observation overlay are as they were. The task is
    /// the previous one with those values re-applied; the run document was neither read
    /// nor parsed.
    Clocks(Box<TaskClockSnapshot>),
}

pub struct TaskClockSnapshot {
    pub revision: TaskReadRevision,
    pub task: ManagerTaskRecord,
    /// The run document's top-level clocks under the new heartbeat, for a reader that keeps
    /// the document decoded.
    pub last_active_status_at: Option<i64>,
    pub last_control_event_at: Option<i64>,
}

impl AlfonsoCoreStore {
    pub(crate) fn full_task_by_session(
        &self,
        session_id: &str,
    ) -> ManagerStoreResult<Option<ManagerTaskRecord>> {
        #[cfg(feature = "test-support")]
        FULL_BY_SESSION_READS.set(FULL_BY_SESSION_READS.get() + 1);
        self.with_read(|conn| {
            let task = conn
                .prepare_cached("SELECT * FROM manager_task WHERE session_id = ?1")?
                .query_row([session_id], |row| crate::manager::row_to_task(conn, row))
                .optional()?;
            task.map(|task| crate::payload_archive::hydrate(conn, task))
                .transpose()
        })
        .map_err(|error| prefrontal_core::manager::store::ManagerStoreError(error.to_string()))
    }

    /// Validate only the task columns used when deciding whether a session awaits
    /// its parent. Heartbeat, retry and archive hydration cannot change these
    /// columns. `None` means the session no longer has a task; `Some(false)` means
    /// the caller must use the current row rather than its held record.
    pub fn parent_wait_fields_match(
        &self,
        session_id: &str,
        task: &ManagerTaskRecord,
    ) -> Result<Option<bool>, CoreStoreError> {
        #[cfg(feature = "test-support")]
        PARENT_WAIT_FIELD_READS.set(PARENT_WAIT_FIELD_READS.get() + 1);
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT background_task_id IS ?2 AND task_state IS ?3 AND status_snapshot IS ?4
                     AND worktree_json IS ?5 AND started_at IS ?6 AND time_created IS ?7
                 FROM manager_task WHERE session_id = ?1",
            )?
            .query_row(
                rusqlite::params![
                    session_id,
                    task.background_task_id,
                    task.task_state,
                    task.status_snapshot,
                    task.worktree_json,
                    task.started_at,
                    task.time_created,
                ],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// The `manager_task_read_revision` token of each named task that exists. Any write to
    /// a task row gives it a new token, so a caller that kept the token it saw before a
    /// read knows the row is unchanged while the token is.
    pub fn task_row_revisions(
        &self,
        tasks: &[&str],
    ) -> Result<std::collections::HashMap<String, Vec<u8>>, CoreStoreError> {
        if tasks.is_empty() {
            return Ok(Default::default());
        }
        let ids = serde_json::to_string(tasks).map_err(|e| CoreStoreError::new(e.to_string()))?;
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT background_task_id,revision FROM manager_task_read_revision
                 WHERE background_task_id IN (SELECT value FROM json_each(?1))",
            )?
            .query_map([ids], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    /// Check the narrow token before touching retained documents. The token and
    /// a changed payload are read in the same SQLite snapshot; failed reads never
    /// validate an older cache entry. Heartbeat and retry rows are compared in
    /// this query rather than writing an extra invalidation token on their hot
    /// paths. Compare their contents too: two cursor writes can share a timestamp,
    /// and removing a retry need not advance the latest timestamp among the remaining rows.
    pub fn task_read_if_changed(
        &self,
        key: TaskReadKey<'_>,
        previous: Option<&TaskReadRevision>,
    ) -> Result<TaskRead, CoreStoreError> {
        self.task_read_since(key, previous, None)
    }

    /// [`Self::task_read_if_changed`] for a reader that also kept the task it read under
    /// `previous`: when only heartbeat clocks moved since, the answer is
    /// [`TaskRead::Clocks`], built from that task without reading the task row or its run
    /// document. A live worker's own status polls and control frames move those clocks
    /// constantly, and each full read restores and parses the whole retained run.
    pub fn task_read_if_changed_from(
        &self,
        key: TaskReadKey<'_>,
        previous: Option<(&TaskReadRevision, &ManagerTaskRecord)>,
    ) -> Result<TaskRead, CoreStoreError> {
        self.task_read_since(
            key,
            previous.map(|(revision, _)| revision),
            previous.map(|(_, task)| task),
        )
    }

    fn task_read_since(
        &self,
        key: TaskReadKey<'_>,
        previous: Option<&TaskReadRevision>,
        previous_task: Option<&ManagerTaskRecord>,
    ) -> Result<TaskRead, CoreStoreError> {
        self.with_read(|c| {
            let Some(revision) = read_revision(c, key)? else {
                return Ok(TaskRead::Missing);
            };
            if previous == Some(&revision) {
                return Ok(TaskRead::Unchanged);
            }
            if let (Some(before), Some(task)) = (previous, previous_task) {
                if let Some(task) = before.rehydrate_clocks(Cow::Borrowed(task), &revision) {
                    let beat = revision
                        .heartbeat
                        .as_ref()
                        .expect("clocks come from a heartbeat");
                    let (last_active_status_at, last_control_event_at) =
                        (beat.last_active_status_at, beat.last_control_event_at);
                    return Ok(TaskRead::Clocks(Box::new(TaskClockSnapshot {
                        revision,
                        task,
                        last_active_status_at,
                        last_control_event_at,
                    })));
                }
            }
            let task = c
                .prepare_cached("SELECT * FROM manager_task WHERE background_task_id=?1")?
                .query_row([&revision.task_id], |r| {
                    crate::payload_archive::full_task(c, r)
                })?;
            // Patch the overlays into the stored text, as `get_task` does, rather than
            // parsing the whole run into a value tree and writing it back out.
            let task = crate::task_run_heartbeat::hydrate(c, task)?;
            Ok(TaskRead::Changed(Box::new(TaskReadSnapshot {
                revision,
                task,
            })))
        })
    }
}

pub(crate) fn read_revision(
    c: &rusqlite::Connection,
    key: TaskReadKey<'_>,
) -> rusqlite::Result<Option<TaskReadRevision>> {
    read_revision_sql(c, key.revision_sql(), key.value())
}

/// A write already knows the observation text. Read only the remaining markers
/// from its transaction so the text needn't be fetched from overflow pages.
pub(crate) fn read_overlay_revision(
    c: &rusqlite::Connection,
    task: &str,
) -> rusqlite::Result<Option<TaskReadRevision>> {
    read_revision_sql(c, &REVISION_SQL[2], task)
}

fn read_revision_sql(
    c: &rusqlite::Connection,
    sql: &str,
    key: &str,
) -> rusqlite::Result<Option<TaskReadRevision>> {
    let mut statement = c.prepare_cached(sql)?;
    let mut rows = statement.query([key])?;
    let Some(first) = rows.next()? else {
        return Ok(None);
    };
    let mut revision = TaskReadRevision::from_row(first)?;
    while let Some(row) = rows.next()? {
        revision.push_retry(row)?;
    }
    Ok(Some(revision))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use serde_json::{json, Value};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const RUN_BODY_BYTES: usize = 256 * 1024;

    thread_local! {
        static RUN_SIZED_REQUESTS: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
    }

    struct RunAllocationProbe;

    fn count_run_sized_request(size: usize) {
        if size >= RUN_BODY_BYTES {
            // Count only on the reading thread, and tolerate thread-local teardown.
            let _ = RUN_SIZED_REQUESTS.try_with(|probe| {
                if let Some((requests, bytes)) = probe.get() {
                    probe.set(Some((requests + 1, bytes + size)));
                }
            });
        }
    }

    unsafe impl GlobalAlloc for RunAllocationProbe {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            count_run_sized_request(layout.size());
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            count_run_sized_request(size);
            unsafe { System.realloc(ptr, layout, size) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: RunAllocationProbe = RunAllocationProbe;

    fn store() -> AlfonsoCoreStore {
        let scratch = crate::ScratchDir::new("task-read-revision");
        let descriptor = crate::dev_descriptor(
            "task-read",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(scratch);
        for id in ["worker", "other"] {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.into(),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
        }
        store.with_conn(|c| c.execute("UPDATE manager_task SET session_id='session',substrate_run_json=?1 WHERE background_task_id='worker'",
            [serde_json::json!({"latest_run_id":"run", "retained":"x".repeat(600_000)}).to_string()])).unwrap();
        store
    }

    fn changed(store: &AlfonsoCoreStore, previous: Option<&TaskReadRevision>) -> TaskReadSnapshot {
        match store
            .task_read_if_changed(TaskReadKey::Session("session"), previous)
            .unwrap()
        {
            TaskRead::Changed(snapshot) => *snapshot,
            _ => panic!("expected a new snapshot"),
        }
    }

    #[test]
    fn overlay_write_refresh_does_not_read_back_observation_pages() {
        fn cache_misses(conn: &rusqlite::Connection, reset: bool) -> i32 {
            let (mut current, mut high) = (0, 0);
            // The borrowed connection owns a live SQLite handle throughout this call.
            let rc = unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut current,
                    &mut high,
                    i32::from(reset),
                )
            };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
            current
        }

        let store = store();
        let key = TaskReadKey::Id("worker");
        store
            .set_task_run_overlay("worker", json!({"latest_run_id": "run"}), 2)
            .unwrap();
        let prior = changed(&store, None);
        let (reader, page_size) = store
            .with_read(|c| {
                c.execute_batch("PRAGMA mmap_size=0; PRAGMA shrink_memory")?;
                cache_misses(c, true);
                let page_size = c.pragma_query_value(None, "page_size", |r| r.get::<_, i32>(0))?;
                Ok((unsafe { c.handle() } as usize, page_size))
            })
            .unwrap();
        // The comparison sees a tiny old overlay; only reading the new one would
        // touch hundreds of overflow pages on the read connection.
        let bytes = 1024 * 1024;
        let snapshot = store
            .set_task_run_overlay_and_refresh(
                &prior.revision,
                &prior.task,
                json!({"latest_run_id": "run", "control_tool_results": ["x".repeat(bytes as usize)]}),
                3,
            )
            .unwrap()
            .expect("the write refreshed the snapshot");
        store
            .with_read(|c| {
                assert_eq!(unsafe { c.handle() } as usize, reader);
                let write_pages = cache_misses(c, false);
                assert!(
                    write_pages < bytes / page_size / 2,
                    "overlay write read {write_pages} pages on the reader"
                );

                // Calibrate the counter against the read-back the write used to do.
                cache_misses(c, true);
                assert_eq!(read_revision(c, key)?.unwrap(), snapshot.revision);
                let read_pages = cache_misses(c, false);
                assert!(
                    read_pages >= bytes / page_size,
                    "full revision read only {read_pages} pages"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(snapshot.task, store.get_task("worker").unwrap().unwrap());
    }

    #[test]
    fn active_at_only_heartbeat_copies_the_cached_run_at_most_once() {
        let store = store();
        store
            .set_task_run_value(
                "worker",
                json!({"latest_run_id": "run", "retained": "x".repeat(RUN_BODY_BYTES)}),
                2,
            )
            .unwrap();
        let tick = |at| {
            assert!(store
                .persist_task_active_run("worker", Some(&json!({"runId": "run", "at": at})), at)
                .unwrap());
        };
        tick(3);
        let first = changed(&store, None);
        let read = || {
            RUN_SIZED_REQUESTS.set(Some((0, 0)));
            let read = store.task_read_if_changed_from(
                TaskReadKey::Id("worker"),
                Some((&first.revision, &first.task)),
            );
            let measured = RUN_SIZED_REQUESTS.take().unwrap();
            (read.unwrap(), measured)
        };
        let (unchanged, baseline) = read();
        assert!(matches!(unchanged, TaskRead::Unchanged));
        assert_eq!(baseline, (0, 0));

        tick(4);
        let (advanced, (requests, bytes)) = read();
        let TaskRead::Clocks(advanced) = advanced else {
            panic!("expected a heartbeat-only refresh");
        };
        assert_eq!(advanced.task, store.get_task("worker").unwrap().unwrap());
        assert_eq!(
            advanced.task.substrate_run_json,
            first.task.substrate_run_json
        );
        assert_ne!(advanced.task.progress_json, first.task.progress_json);
        let run_len = first.task.substrate_run_json.as_ref().unwrap().len();
        assert!(run_len >= RUN_BODY_BYTES);
        assert!(requests <= 1 && bytes <= run_len, "a {run_len}-byte run requested {bytes} bytes in {requests} run-sized allocations or reallocations");
    }

    #[test]
    fn unchanged_task_revision_does_not_read_or_decode_retained_payloads() {
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let store = store();
        let first = changed(&store, None);
        let parses = crate::task_run_heartbeat::RUN_PARSES.with(std::cell::Cell::get);
        store.deny_sql_function("json_valid", &DENIED);
        for _ in 0..100 {
            assert!(matches!(
                store
                    .task_read_if_changed(TaskReadKey::Id("worker"), Some(&first.revision))
                    .unwrap(),
                TaskRead::Unchanged
            ));
        }
        assert_eq!(
            DENIED.load(Ordering::SeqCst),
            0,
            "revision checks do not parse retained JSON"
        );
        assert_eq!(
            crate::task_run_heartbeat::RUN_PARSES.with(std::cell::Cell::get),
            parses
        );
        store.clear_sql_fault();
        store.with_conn(|c| c.execute("UPDATE manager_task SET description='unrelated' WHERE background_task_id='other'", [])).unwrap();
        assert!(matches!(
            store
                .task_read_if_changed(TaskReadKey::Session("session"), Some(&first.revision))
                .unwrap(),
            TaskRead::Unchanged
        ));
    }

    #[test]
    fn heartbeat_clock_writes_reapply_to_the_previous_task_without_reading_the_run() {
        let store = store();
        store.with_conn(|c| c.execute(
            "INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json,last_active_status_at,active_run_id,active_at)
             VALUES('worker',10,'{\"latest_run_id\":\"run\"}',5,'run',6)", [])).unwrap();
        let first = changed(&store, None);
        let (mut revision, mut task) = (first.revision, first.task);
        let parses = || crate::task_run_heartbeat::RUN_PARSES.with(std::cell::Cell::get);
        let mut clock_reads = 0;
        for sql in [
            "UPDATE manager_task_run_heartbeat SET last_active_status_at=20,time_updated=20 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET active_at=21,time_updated=21 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=22,time_updated=22 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=NULL,last_active_status_at=NULL WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET active_run_id='next-run',active_at=23 WHERE background_task_id='worker'",
            // A heartbeat time below the hydrated time can't be re-applied: the row's own
            // time is no longer known.
            "UPDATE manager_task_run_heartbeat SET time_updated=0 WHERE background_task_id='worker'",
            // Dropping the active pair would need the row's own progress entry back.
            "UPDATE manager_task_run_heartbeat SET active_run_id=NULL,active_at=NULL,time_updated=30 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET run_observation_json='{\"latest_run_id\":\"other\"}',time_updated=31 WHERE background_task_id='worker'",
            "UPDATE manager_task SET description='edited' WHERE background_task_id='worker'",
            "INSERT INTO manager_task_mason_report_retry(background_task_id,run_id,started_at,last_attempt_at,failures,time_updated) VALUES('worker','run',1,12,1,12)",
        ] {
            store.with_conn(|c| c.execute(sql, [])).unwrap();
            let before = parses();
            let read = store
                .task_read_if_changed_from(TaskReadKey::Session("session"), Some((&revision, &task)))
                .unwrap();
            let read_parses = parses() - before;
            let full = store.get_task("worker").unwrap().unwrap();
            let clocks_only = sql.contains("manager_task_run_heartbeat")
                && !sql.contains("run_observation_json")
                && !sql.contains("time_updated=0")
                && !sql.contains("active_run_id=NULL");
            (revision, task) = match read {
                TaskRead::Clocks(snapshot) => {
                    assert!(clocks_only, "only a clock write may skip the full read: {sql}");
                    assert_eq!(read_parses, 0, "a clock-only change must not parse the run: {sql}");
                    let run: Value = serde_json::from_str(snapshot.task.substrate_run_json.as_deref().unwrap()).unwrap();
                    assert_eq!(run.get("last_active_status_at").and_then(Value::as_i64), snapshot.last_active_status_at, "{sql}");
                    assert_eq!(run.get("last_control_event_at").and_then(Value::as_i64), snapshot.last_control_event_at, "{sql}");
                    clock_reads += 1;
                    (snapshot.revision, snapshot.task)
                }
                TaskRead::Changed(snapshot) => {
                    assert!(!clocks_only, "a clock-only change must reuse the previous task: {sql}");
                    (snapshot.revision, snapshot.task)
                }
                _ => panic!("expected a new snapshot: {sql}"),
            };
            assert_eq!(task, full, "the re-applied task must match a full read byte for byte: {sql}");
        }
        assert_eq!(clock_reads, 5);
    }

    #[test]
    fn task_revision_covers_metadata_and_every_overlay_write_and_rollback() {
        let store = store();
        let mut snapshot = changed(&store, None);
        for sql in [
            "UPDATE manager_task SET progress_json='{\"wait\":true}',worktree_json='{\"path\":\"/new\"}',model_json='{}',finalized_at=4 WHERE background_task_id='worker'",
            "INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json) VALUES('worker',10,'{\"latest_run_id\":\"new-run\"}')",
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=11,time_updated=11 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET run_observation_json='{\"latest_run_id\":\"same-clock-run\"}' WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET last_control_event_at=NULL WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET model_content_run_id='same-clock-run',last_model_content_at=11 WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET background_task_id='other' WHERE background_task_id='worker'",
            "UPDATE manager_task_run_heartbeat SET background_task_id='worker' WHERE background_task_id='other'",
            "INSERT INTO manager_task_mason_report_retry(background_task_id,run_id,started_at,last_attempt_at,failures,time_updated) VALUES('worker','new-run',1,12,1,12)",
            "UPDATE manager_task_mason_report_retry SET failures=2,time_updated=13 WHERE background_task_id='worker'",
            "INSERT INTO manager_task_mason_report_retry(background_task_id,run_id,started_at,last_attempt_at,failures,time_updated) VALUES('worker','older-run',1,2,1,2)",
            "UPDATE manager_task_mason_report_retry SET failures=2 WHERE background_task_id='worker' AND run_id='older-run'",
            "DELETE FROM manager_task_mason_report_retry WHERE background_task_id='worker' AND run_id='older-run'",
            "UPDATE manager_task_mason_report_retry SET background_task_id='other' WHERE background_task_id='worker'",
            "UPDATE manager_task_mason_report_retry SET background_task_id='worker' WHERE background_task_id='other'",
            "DELETE FROM manager_task_mason_report_retry WHERE background_task_id='worker'",
            "DELETE FROM manager_task_run_heartbeat WHERE background_task_id='worker'",
            "UPDATE manager_task SET substrate_run_json='not JSON' WHERE background_task_id='worker'",
        ] {
            store.with_conn(|c| c.execute(sql, [])).unwrap();
            let fresh = changed(&store, Some(&snapshot.revision));
            assert_ne!(fresh.revision, snapshot.revision, "{sql}");
            if sql.contains("manager_task_run_heartbeat") || sql.contains("manager_task_mason_report_retry") {
                assert_eq!(fresh.revision.token, snapshot.revision.token, "overlay writes must not dirty the task token: {sql}");
            }
            let full = store.get_task("worker").unwrap().unwrap();
            assert_eq!(fresh.task.substrate_run_json, full.substrate_run_json, "{sql}");
            assert_eq!(fresh.task.progress_json, full.progress_json, "{sql}");
            assert_eq!(fresh.task.time_updated, full.time_updated, "{sql}");
            snapshot = fresh;
        }
        store.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("UPDATE manager_task SET session_id='rolled-back' WHERE background_task_id='worker'", [])?;
            tx.rollback()
        }).unwrap();
        assert!(matches!(
            store
                .task_read_if_changed(TaskReadKey::Id("worker"), Some(&snapshot.revision))
                .unwrap(),
            TaskRead::Unchanged
        ));
        store.with_conn(|c| c.execute("UPDATE manager_task SET session_id='replacement' WHERE background_task_id='worker'", [])).unwrap();
        assert!(matches!(
            store
                .task_read_if_changed(TaskReadKey::Session("session"), Some(&snapshot.revision))
                .unwrap(),
            TaskRead::Missing
        ));
        let replacement = store
            .task_read_if_changed(
                TaskReadKey::Session("replacement"),
                Some(&snapshot.revision),
            )
            .unwrap();
        let TaskRead::Changed(replacement) = replacement else {
            panic!("session change must invalidate");
        };
        let previous = replacement.revision;
        store
            .with_conn(|c| {
                c.execute(
                    "DELETE FROM manager_task WHERE background_task_id='worker'",
                    [],
                )
            })
            .unwrap();
        assert!(matches!(
            store
                .task_read_if_changed(TaskReadKey::Id("worker"), Some(&previous))
                .unwrap(),
            TaskRead::Missing
        ));
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "worker".into(),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                20,
            )
            .unwrap();
        assert!(matches!(
            store
                .task_read_if_changed(TaskReadKey::Id("worker"), Some(&previous))
                .unwrap(),
            TaskRead::Changed(_)
        ));
    }

    /// Row revisions move with any write to the row and with nothing else.
    #[test]
    fn row_revisions_move_only_with_their_own_row() {
        let store = store();
        let before = store
            .task_row_revisions(&["worker", "other", "missing"])
            .unwrap();
        assert_eq!(before.len(), 2, "a missing task has no revision");
        store.with_conn(|c| c.execute_batch(
            "UPDATE manager_task SET progress_json='{\"probe\":1}' WHERE background_task_id='worker';
             INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,last_active_status_at) VALUES('other',9,9);")).unwrap();
        let after = store.task_row_revisions(&["worker", "other"]).unwrap();
        assert_ne!(
            before["worker"], after["worker"],
            "a row write moves the revision"
        );
        assert_eq!(
            before["other"], after["other"],
            "a heartbeat write does not"
        );
        assert!(store.task_row_revisions(&[]).unwrap().is_empty());
    }

    /// A worker reader decodes the run it gets from a changed read, so that read must
    /// hand over the same text `get_task` returns, overlays patched in, without parsing
    /// the whole run into a value tree (and, with an overlay, writing it back out).
    #[test]
    fn changed_read_patches_overlays_into_the_run_text_without_building_the_run() {
        let store = store();
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO manager_task_run_heartbeat(background_task_id,time_updated,run_observation_json,last_control_event_at)
                     VALUES('worker',10,?1,9)",
                    [serde_json::json!({"latest_run_id": "run", "control_tool_calls": ["call-1", "call-2"]})
                        .to_string()],
                )
            })
            .unwrap();
        crate::task_run_heartbeat::RUN_VALUE_BUILDS.with(|count| count.set(0));
        let snapshot = changed(&store, None);
        assert_eq!(
            crate::task_run_heartbeat::RUN_VALUE_BUILDS.with(std::cell::Cell::get),
            0,
            "a changed read built the whole run document"
        );
        let full = store.get_task("worker").unwrap().unwrap();
        assert_eq!(snapshot.task.substrate_run_json, full.substrate_run_json);
        let run: Value =
            serde_json::from_str(snapshot.task.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            run["control_tool_calls"],
            serde_json::json!(["call-1", "call-2"])
        );
        assert_eq!(run["last_control_event_at"], 9);
        assert_eq!(run["retained"].as_str().map(str::len), Some(600_000));
    }
}
