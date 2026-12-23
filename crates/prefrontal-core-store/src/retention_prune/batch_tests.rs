use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const NOW: i64 = 100 * 86_400_000;

fn fixture() -> (ScratchDir, AlfonsoCoreStore, Vec<String>) {
    let scratch = ScratchDir::new("retention-batches");
    let path = scratch.path().join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("retention-batches", path.to_string_lossy()))
            .unwrap();
    // Include a legacy orphan with neither a consult nor a terminal tombstone;
    // retention cannot prove its parent finished and must keep the child.
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let cutoff = terminal_cutoff(NOW, 7);
    let expected: Vec<_> = (0..RETENTION_WRITE_BATCH * 2 + 5)
        .map(|n| format!("old-{n:04}"))
        .collect();
    for id in expected.iter().map(String::as_str).chain([
        "open",
        "young-parent",
        "young-child",
        "refired",
        "orphan",
    ]) {
        if id != "orphan" {
            tx.execute("INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional,caller_project_id_provisional_since) VALUES (?1,'verdict','test','/tmp','{}','{}',?2,1,?3,'/tmp','fixture-project',0,NULL)",
                params![id, if id == "open" { "fanout" } else { "done" }, if id == "young-parent" { cutoff + 1 } else { cutoff }]).unwrap();
        }
        tx.execute("INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?1,'{}',0,?2)",
            params![id, if id == "young-child" { cutoff + 1 } else { cutoff }]).unwrap();
    }
    tx.execute("INSERT INTO campaign (campaign_id,phase,created_at,updated_at,refired_from) VALUES ('successor','done',1,1,'refired')", []).unwrap();
    tx.commit().unwrap();
    (scratch, store, expected)
}

struct Trace<'a> {
    store: &'a AlfonsoCoreStore,
    statements: Vec<(String, bool)>,
}

unsafe extern "C" fn trace_statement(
    _: u32,
    context: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
) -> i32 {
    let trace = &mut *context.cast::<Trace<'_>>();
    let sql = rusqlite::ffi::sqlite3_sql(statement.cast());
    if !sql.is_null() {
        trace.statements.push((
            std::ffi::CStr::from_ptr(sql).to_string_lossy().into_owned(),
            trace.store.writer_is_held_for_test(),
        ));
    }
    0
}

#[test]
fn retention_child_prune_commits_bounded_batches_with_unchanged_survivors() {
    let (_scratch, store, expected) = fixture();
    let mut trace = Box::new(Trace {
        store: &store,
        statements: Vec::new(),
    });
    let context = (&mut *trace as *mut Trace<'_>) as usize;
    let install = |conn: &Connection| {
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_PROFILE as u32,
                    Some(trace_statement),
                    context as *mut std::ffi::c_void,
                )
            },
            rusqlite::ffi::SQLITE_OK
        );
        Ok(())
    };
    store.with_conn(install).unwrap();
    store.with_read(install).unwrap();
    let removed = store.prune_synthesis_results(NOW, 7, expected.len());
    let uninstall = |conn: &Connection| {
        unsafe {
            rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
        }
        Ok(())
    };
    store.with_conn(uninstall).unwrap();
    store.with_read(uninstall).unwrap();
    assert_eq!(removed.unwrap(), expected.len());
    let mut in_transaction = false;
    let mut rows = 0;
    let mut commits = Vec::new();
    for (sql, writer) in &trace.statements {
        if sql.contains("SELECT x.rowid,x.consult_id") || sql.starts_with("SELECT x.rowid FROM") {
            assert!(
                !writer,
                "candidate and orphan scans must use a reader: {sql}"
            );
        }
        if !writer {
            continue;
        }
        if sql == "BEGIN IMMEDIATE" {
            assert!(!in_transaction);
            in_transaction = true;
            rows = 0;
        } else if sql.starts_with("DELETE FROM synthesis_result") {
            assert!(in_transaction);
            rows += 1;
            assert!(rows <= RETENTION_WRITE_BATCH);
        } else if sql == "COMMIT" && in_transaction {
            commits.push(rows);
            in_transaction = false;
        }
    }
    assert!(!in_transaction);
    assert_eq!(commits, [RETENTION_WRITE_BATCH, RETENTION_WRITE_BATCH, 5]);
    let survivors = store
        .with_read(|conn| {
            conn.prepare("SELECT consult_id FROM synthesis_result ORDER BY consult_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(
        survivors,
        ["open", "orphan", "refired", "young-child", "young-parent"]
    );
}

#[test]
fn retention_child_prune_failure_preserves_committed_batches_and_resumes() {
    let (_scratch, store, expected) = fixture();
    let fail_at = &expected[RETENTION_WRITE_BATCH + 2];
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER fail_retention BEFORE DELETE ON synthesis_result
         WHEN OLD.consult_id='{fail_at}' BEGIN SELECT RAISE(ABORT,'stop batch'); END;"
            ))
        })
        .unwrap();
    assert!(store
        .prune_synthesis_results(NOW, 7, expected.len())
        .is_err());
    let remaining = store.with_read(|conn| {
        conn.prepare("SELECT consult_id FROM synthesis_result WHERE consult_id LIKE 'old-%' ORDER BY consult_id")?
            .query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    assert_eq!(remaining, expected[RETENTION_WRITE_BATCH..]);
    store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_retention"))
        .unwrap();
    assert_eq!(
        store
            .prune_synthesis_results(NOW, 7, expected.len())
            .unwrap(),
        remaining.len()
    );
}
