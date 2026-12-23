use super::*;

fn store(label: &str) -> (crate::ScratchDir, crate::AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

/// Prepare `distinct` different statements through the cache, then report how
/// many statements the connection still holds.
fn cache_distinct(conn: &Connection, distinct: usize) -> rusqlite::Result<usize> {
    for n in 0..distinct {
        conn.prepare_cached(&format!("SELECT {n} AS statement_cache_probe"))?
            .query_row([], |_| Ok(()))?;
    }
    Ok(live_statements(conn))
}

/// The writer and the pooled readers keep more than rusqlite's default of 16
/// cached statements, so a path that uses many statements keeps them compiled.
#[test]
fn writer_and_readers_keep_more_than_sixteen_cached_statements() {
    let (_dir, store) = store("statement-cache-capacity");
    let reader = store.with_read(|conn| cache_distinct(conn, 40)).unwrap();
    assert!(reader >= 40, "a reader kept only {reader} statements");
    let writer = store.with_conn(|conn| cache_distinct(conn, 40)).unwrap();
    assert!(writer >= 40, "the writer kept only {writer} statements");
}

#[test]
fn store_connections_use_query_planner_stability() {
    let (dir, store) = store("statement-cache-qpsg");
    let enabled = |conn: &Connection| conn.db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG);
    assert!(store.with_conn(enabled).unwrap());
    assert!(store.with_read(enabled).unwrap());
    drop(store);

    let reader = crate::AlfonsoCoreStore::open_read_only(&crate::dev_descriptor(
        "statement-cache-qpsg",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    assert!(reader.with_read(enabled).unwrap());
    reader
        .with_read(|conn| {
            let archive = crate::payload_archive::open_read_keeper(conn)?.unwrap();
            assert!(enabled(&archive)?);
            Ok(())
        })
        .unwrap();
}

/// Ordinary commits on the writer do not expire a pooled reader's cached
/// statements: the reader's cached read keeps its compiled program.
#[test]
fn cached_reads_are_not_recompiled_after_ordinary_commits() {
    let (_dir, store) = store("statement-cache-reprepare");
    let sql = "SELECT count(*) FROM manager_task WHERE background_task_id=?1";
    for n in 0..20 {
        let task = format!("task-{n}");
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
                     VALUES(?1,'running',1,1)",
                    [&task],
                )
            })
            .unwrap();
        let (found, reprepares) = store
            .with_read(|c| {
                let found: i64 = c.prepare_cached(sql)?.query_row([&task], |r| r.get(0))?;
                Ok((found, statement_reprepares(c)))
            })
            .unwrap();
        assert_eq!(found, 1);
        assert_eq!(reprepares, 0, "after commit {n}");
    }
}

#[test]
fn control_frame_and_scope_reads_keep_their_compiled_statements() {
    let (_dir, store) = store("statement-cache-task-run");
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,task_state,time_created,time_updated)
                 VALUES('task-a','session-a','running','running',1,1),
                       ('task-b','session-b','running','running',1,1)",
            )
        })
        .unwrap();
    store
        .with_read(|c| {
            c.flush_prepared_statement_cache();
            Ok(())
        })
        .unwrap();
    let measures = || {
        store
            .with_read(|c| Ok((live_statements(c), statement_reprepares(c))))
            .unwrap()
    };
    let baseline = measures();
    assert!(store
        .task_run_state_by_session("session-a")
        .unwrap()
        .is_some());
    assert_eq!(measures(), (baseline.0 + 1, baseline.1));
    assert!(store.task_run_revision("task-a").unwrap().is_some());
    assert_eq!(measures(), (baseline.0 + 2, baseline.1));
    assert!(store
        .task_run_projection_by_session("session-a")
        .unwrap()
        .is_some());
    // The full projection also caches its heartbeat lookup.
    let warm = (baseline.0 + 4, baseline.1);
    assert_eq!(measures(), warm);

    for (task, session) in [("task-b", "session-b"), ("task-a", "session-a")] {
        assert!(store.task_run_state_by_session(session).unwrap().is_some());
        let revision = store.task_run_revision(task).unwrap().unwrap();
        assert_eq!(revision.session_id.as_deref(), Some(session));
        let projection = store
            .task_run_projection_by_session(session)
            .unwrap()
            .unwrap();
        assert_eq!(projection.task_id, task);
        assert_eq!(measures(), warm, "cache reuse after binding {session}");
    }
}
