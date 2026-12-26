//! Counts the statements that a test's code runs on one connection.

use std::ffi::{c_int, c_uint, c_void};

use rusqlite::{ffi, Connection};

unsafe extern "C" fn count_statement(
    _event: c_uint,
    count: *mut c_void,
    _statement: *mut c_void,
    _sql: *mut c_void,
) -> c_int {
    // SAFETY: `counted` passes a live counter and removes the trace before it returns.
    unsafe { *count.cast::<usize>() += 1 };
    0
}

/// What `run` returns, and how many statements it ran on `c`, those of triggers included.
pub(crate) fn counted<T>(c: &Connection, run: impl FnOnce() -> T) -> (T, usize) {
    let mut count = 0_usize;
    // SAFETY: the callback runs only inside `run`, while `count` is alive.
    unsafe {
        ffi::sqlite3_trace_v2(
            c.handle(),
            ffi::SQLITE_TRACE_STMT as u32,
            Some(count_statement),
            (&raw mut count).cast(),
        );
    }
    let result = run();
    // SAFETY: the handle is live for this borrow.
    unsafe { ffi::sqlite3_trace_v2(c.handle(), 0, None, std::ptr::null_mut()) };
    (result, count)
}
