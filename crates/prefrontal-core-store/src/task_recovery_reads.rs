use prefrontal_core::manager::{ManagerStoreError, ManagerTaskRecord};
use rusqlite::Params;

use crate::{manager::row_to_task_projection, AlfonsoCoreStore};

impl AlfonsoCoreStore {
    /// Full records only for tasks that can need completion recovery on boot.
    pub fn boot_completing_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.worker_recovery_tasks("AND task_state='completing'", [])
    }

    /// Full records only for tasks that can need settled-create recovery.
    pub fn settled_create_recovery_tasks(
        &self,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.worker_recovery_tasks("AND task_state='starting'", [])
    }

    /// Full records only for tasks that may still need to confirm the runner loaded their plan.
    /// The caller checks the typed run state and deadlines before probing.
    pub fn first_send_probe_tasks(&self) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        // A legacy admitted send can have no saved plan, so keep its run ID as a candidate.
        // For archived rows, the caller checks the run summary retained in the live store.
        self.worker_recovery_tasks(
            "AND task_state='running' AND session_id<>'' AND substrate NOT IN ('','opencode','pi')
              AND CASE
                WHEN substrate_run_archive_sha256 IS NOT NULL THEN 1
                WHEN first_send_confirmed=1 THEN 0
                WHEN json_valid(substrate_run_json) THEN
                  json_type(substrate_run_json,'$.plan.baseline') IS NOT 'object'
                  AND (json_type(substrate_run_json,'$.plan')='object'
                       OR json_type(substrate_run_json,'$.mason_initial_run_id')='text')
                ELSE 0
              END",
            [],
        )
    }

    /// Full records only for scheduled resumes or live provider retries.
    pub fn session_error_resume_tasks(
        &self,
        now: i64,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.worker_recovery_tasks(
            "AND CASE WHEN json_valid(progress_json) THEN
                (task_state='running' AND json_type(progress_json,'$.brocaProviderRetry.pending')='object')
                OR (json_type(progress_json,'$.sessionErrorAutoResume.resumeAt')='integer'
                    AND json_extract(progress_json,'$.sessionErrorAutoResume.resumeAt')<=?1)
                OR (json_type(progress_json,'$.capacityClass.resumeAt')='integer'
                    AND json_extract(progress_json,'$.capacityClass.resumeAt')<=?1)
              ELSE 0 END",
            [now],
        )
    }

    fn worker_recovery_tasks(
        &self,
        predicate: &str,
        params: impl Params,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|conn| {
            let rows = conn
                .prepare_cached(&format!(
                    "SELECT * FROM manager_task WHERE recovery_state != 'terminal'
                     AND task_state NOT IN ('completed','error','cancelled','interrupt')
                     {predicate} ORDER BY time_created"
                ))?
                .query_map(params, row_to_task_projection)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(conn, rows)
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    use rusqlite::params;
    use serde_json::json;

    fn setup() -> AlfonsoCoreStore {
        let scratch = crate::ScratchDir::new("task-recovery-reads");
        let descriptor = crate::dev_descriptor(
            "task-recovery-reads",
            scratch.join("store.db").to_string_lossy(),
        );
        crate::open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(scratch)
    }

    fn seed(store: &AlfonsoCoreStore, id: &str, substrate: &str, run: &str, progress: &str) {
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
        store
            .set_task_session(id, &format!("ses-{id}"), 1, 1)
            .unwrap();
        store.with_conn(|conn| conn.execute(
            "UPDATE manager_task SET substrate=?2, substrate_run_json=?3, progress_json=?4 WHERE background_task_id=?1",
            params![id, substrate, run, progress],
        )).unwrap();
    }

    fn ids(tasks: Vec<ManagerTaskRecord>) -> Vec<String> {
        let mut ids = tasks
            .into_iter()
            .map(|row| row.background_task_id)
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    #[test]
    fn boot_recovery_reads_hydrate_only_the_requested_durable_state() {
        let store = setup();
        let run = json!({"payload": "x".repeat(128 * 1024)}).to_string();
        for n in 0..4 {
            seed(&store, &format!("running-{n}"), "broca", &run, "{}");
        }
        let parses = crate::task_run_heartbeat::run_parses_on_this_thread;
        let before = parses();
        assert!(store.boot_completing_tasks().unwrap().is_empty());
        assert_eq!(
            parses() - before,
            0,
            "no completion candidates were hydrated"
        );
        assert!(store.settled_create_recovery_tasks().unwrap().is_empty());
        assert_eq!(parses() - before, 0, "no create candidates were hydrated");

        for (id, state, recovery) in [
            ("starting", "starting", "live"),
            ("completing", "completing", "live"),
            ("terminal", "completing", "terminal"),
        ] {
            seed(&store, id, "broca", &run, "{}");
            store.with_conn(|conn| conn.execute(
                "UPDATE manager_task SET task_state=?2, recovery_state=?3 WHERE background_task_id=?1",
                params![id, state, recovery],
            )).unwrap();
        }
        let before = parses();
        assert_eq!(ids(store.boot_completing_tasks().unwrap()), ["completing"]);
        assert_eq!(parses() - before, 1);
        assert_eq!(
            ids(store.settled_create_recovery_tasks().unwrap()),
            ["starting"]
        );
        assert_eq!(parses() - before, 2);
    }

    #[test]
    fn first_send_probe_tasks_keep_unconfirmed_and_legacy_sends_without_hydrating_confirmed_runs() {
        let store = setup();
        let payload_bytes = 232 * 1024;
        let confirmed =
            json!({"plan":{"baseline":{}}, "payload":"x".repeat(payload_bytes)}).to_string();
        let parses = crate::task_run_heartbeat::run_write_parses_on_this_thread;
        let before = parses();
        for n in 0..29 {
            let id = format!("confirmed-{n}");
            seed(&store, &id, "broca", "{}", "{}");
            store
                .set_task_substrate_run_json(&id, Some(&confirmed), 2)
                .unwrap();
        }
        assert_eq!(parses() - before, 29, "each incoming run is decoded once");
        seed(&store, "pending", "thalamus-opencode", "{}", "{}");
        store
            .set_task_substrate_run_json("pending", Some(r#"{"plan":{}}"#), 2)
            .unwrap();
        seed(
            &store,
            "legacy",
            "broca",
            "{\"mason_initial_run_id\":\"admitted\"}",
            "{}",
        );
        seed(&store, "opencode", "opencode", "{\"plan\":{}}", "{}");
        seed(&store, "malformed", "broca", "{", "{}");
        seed(&store, "archived", "broca", "{}", "{}");
        store.with_conn(|conn| conn.execute(
            "UPDATE manager_task SET substrate_run_archive_sha256='archive', substrate_run_scan_json='{}',
                 first_send_confirmed=1
             WHERE background_task_id='archived'",
            [],
        )).unwrap();
        let (reader, page_size) = store
            .with_read(|conn| {
                conn.execute_batch("PRAGMA mmap_size=0; PRAGMA shrink_memory")?;
                let page_size =
                    conn.pragma_query_value(None, "page_size", |r| r.get::<_, u32>(0))?;
                cache_misses(conn, true);
                Ok((unsafe { conn.handle() } as usize, page_size as usize))
            })
            .unwrap();
        assert_eq!(
            ids(store.first_send_probe_tasks().unwrap()),
            ["archived", "legacy", "pending"]
        );
        let pages = store
            .with_read(|conn| {
                assert_eq!(unsafe { conn.handle() } as usize, reader);
                Ok(cache_misses(conn, false))
            })
            .unwrap();
        eprintln!(
            "first-send probe missed {pages} pages ({} bytes)",
            pages * page_size
        );
        assert!(
            pages * page_size < 29 * payload_bytes / 8,
            "first-send probe missed {pages} pages ({} bytes) for 29 confirmed runs",
            pages * page_size,
        );
    }

    #[test]
    fn first_send_confirmation_is_replaced_with_the_plan_on_retry() {
        let store = setup();
        let pending = json!({"plan":{"baseline":null}});
        seed(&store, "retry", "broca", &pending.to_string(), "{}");
        assert_eq!(ids(store.first_send_probe_tasks().unwrap()), ["retry"]);

        let confirmed = json!({"plan":{"baseline":{}}});
        let parses = crate::task_run_heartbeat::run_write_parses_on_this_thread;
        let before = parses();
        store
            .set_task_run_poll_value("retry", pending.clone(), confirmed, None, 2)
            .unwrap();
        assert_eq!(parses() - before, 0, "the incoming run is already decoded");
        assert!(store.first_send_probe_tasks().unwrap().is_empty());
        assert_eq!(confirmation(&store, "retry"), Some(true));

        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                crate::task_run_heartbeat::replace_run_in_transaction(
                    &tx,
                    "retry",
                    &pending.to_string(),
                    3,
                )?;
                tx.commit()
            })
            .unwrap();
        assert_eq!(confirmation(&store, "retry"), None);
        assert_eq!(ids(store.first_send_probe_tasks().unwrap()), ["retry"]);
    }

    fn confirmation(store: &AlfonsoCoreStore, id: &str) -> Option<bool> {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT first_send_confirmed FROM manager_task WHERE background_task_id=?1",
                    [id],
                    |r| r.get(0),
                )
            })
            .unwrap()
    }

    fn cache_misses(conn: &rusqlite::Connection, reset: bool) -> usize {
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
        current as usize
    }

    #[test]
    fn session_error_resume_tasks_keep_due_and_legacy_rows_and_provider_retries() {
        let store = setup();
        let run = json!({"payload":"x".repeat(4096)}).to_string();
        seed(&store, "none", "opencode", &run, "{}");
        seed(&store, "malformed", "opencode", &run, "{");
        seed(
            &store,
            "future",
            "opencode",
            &run,
            r#"{"sessionErrorAutoResume":{"resumeAt":11}}"#,
        );
        seed(
            &store,
            "modern",
            "opencode",
            &run,
            r#"{"sessionErrorAutoResume":{"resumeAt":10}}"#,
        );
        seed(
            &store,
            "legacy",
            "opencode",
            &run,
            r#"{"capacityClass":{"resumeAt":9}}"#,
        );
        seed(
            &store,
            "provider",
            "broca",
            &run,
            r#"{"brocaProviderRetry":{"pending":{}}}"#,
        );
        assert_eq!(
            ids(store.session_error_resume_tasks(10).unwrap()),
            ["legacy", "modern", "provider"]
        );
    }
}
