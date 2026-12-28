use rusqlite::Connection;

fn misses(c: &Connection, reset: bool) -> i32 {
    let (mut current, mut high) = (0, 0);
    // The borrowed connection owns the live handle for this call.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            c.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut current,
            &mut high,
            i32::from(reset),
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    current
}

pub(crate) fn count<T>(c: &Connection, read: impl FnOnce() -> T) -> (T, i32) {
    c.query_row("SELECT count(*) FROM sqlite_schema", [], |row| {
        row.get::<_, i64>(0)
    })
    .unwrap();
    c.execute_batch("PRAGMA shrink_memory").unwrap();
    misses(c, true);
    let result = read();
    (result, misses(c, false))
}
