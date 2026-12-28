use std::ffi::{c_int, c_uint, c_void, CStr};

use rusqlite::{ffi, Connection};

use crate::{dev_descriptor, open_cut_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

pub(crate) fn traced<T>(conn: &Connection, run: impl FnOnce() -> T) -> (T, Vec<String>) {
    unsafe extern "C" fn record(
        _: c_uint,
        context: *mut c_void,
        statement: *mut c_void,
        text: *mut c_void,
    ) -> c_int {
        // SQLite borrows both strings for the duration of this callback.
        let (statements, sql, text) = unsafe {
            (
                &mut *context.cast::<Vec<String>>(),
                CStr::from_ptr(ffi::sqlite3_sql(statement.cast())),
                CStr::from_ptr(text.cast()),
            )
        };
        if !text.to_bytes().starts_with(b"--") {
            statements.push(sql.to_string_lossy().into_owned());
        }
        0
    }
    struct Clear<'a>(&'a Connection);
    impl Drop for Clear<'_> {
        fn drop(&mut self) {
            // Unregister on the same connection, including if the observation panics.
            unsafe { ffi::sqlite3_trace_v2(self.0.handle(), 0, None, std::ptr::null_mut()) };
        }
    }
    let mut statements = Vec::<String>::new();
    // The callback runs synchronously and is removed before the vector goes away.
    assert_eq!(
        unsafe {
            ffi::sqlite3_trace_v2(
                conn.handle(),
                ffi::SQLITE_TRACE_STMT as c_uint,
                Some(record),
                (&mut statements as *mut Vec<String>).cast(),
            )
        },
        ffi::SQLITE_OK
    );
    let clear = Clear(conn);
    let result = run();
    drop(clear);
    (result, statements)
}

pub(crate) fn cold_read<T>(conn: &Connection, run: impl FnOnce() -> T) -> (T, i32) {
    conn.execute_batch("PRAGMA shrink_memory").unwrap();
    let misses = |reset| {
        let (mut current, mut high) = (0, 0);
        // The borrowed connection owns the live handle for both samples.
        assert_eq!(
            unsafe {
                ffi::sqlite3_db_status(
                    conn.handle(),
                    ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut current,
                    &mut high,
                    reset,
                )
            },
            ffi::SQLITE_OK
        );
        current
    };
    misses(1);
    let result = run();
    (result, misses(0))
}

pub(crate) fn print_plan(conn: &Connection, sql: &str, bindings: impl rusqlite::Params) {
    let has_stats: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='sqlite_stat1')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        !has_stats,
        "the page fixture must use plans without ANALYZE"
    );
    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let details = statement
        .query_map(bindings, |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    eprintln!("{sql}\n{}", details.join("\n"));
}

pub(crate) fn migrated_store() -> AlfonsoCoreStore {
    let scratch = ScratchDir::new("app-read-pages");
    open_cut_migrated_for_tests(&dev_descriptor(
        "app-read-pages",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}
