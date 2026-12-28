//! Counts the statements that a test's code runs on one connection.

use std::ffi::{c_int, c_uint, c_void};

use rusqlite::{ffi, Connection};

#[cfg(test)]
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
#[cfg(test)]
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

#[cfg(feature = "test-support")]
mod pooled {
    use super::*;
    use std::{cell::RefCell, collections::HashSet};

    #[derive(Debug, Default)]
    pub struct PooledReadCost {
        pub statements: usize,
        pub pages: usize,
    }

    #[derive(Default)]
    struct Measurement {
        cost: PooledReadCost,
        readers: HashSet<usize>,
    }

    thread_local! {
        static MEASURING: RefCell<Option<Measurement>> = const { RefCell::new(None) };
    }

    /// Count SQL and SQLite page-cache misses inside store reader callbacks on
    /// this thread. Discard each reader's free cached pages the first time that
    /// the sample uses it. Pool management and writer statements are excluded.
    pub fn measure_pooled_reads_for_test<T>(run: impl FnOnce() -> T) -> (T, PooledReadCost) {
        struct Restore(Option<Measurement>);
        impl Drop for Restore {
            fn drop(&mut self) {
                MEASURING.with(|state| *state.borrow_mut() = self.0.take());
            }
        }
        let _restore = Restore(MEASURING.with(|state| state.replace(Some(Measurement::default()))));
        let result = run();
        let measurement = MEASURING.with(|state| state.take().unwrap());
        (result, measurement.cost)
    }

    unsafe extern "C" fn trace(_: c_uint, _: *mut c_void, _: *mut c_void, _: *mut c_void) -> c_int {
        MEASURING.with_borrow_mut(|state| {
            if let Some(state) = state {
                state.cost.statements += 1;
            }
        });
        0
    }

    fn misses(conn: &Connection) -> i32 {
        let (mut current, mut high) = (0, 0);
        // The connection stays borrowed for the synchronous counter read.
        unsafe {
            ffi::sqlite3_db_status(
                conn.handle(),
                ffi::SQLITE_DBSTATUS_CACHE_MISS,
                &mut current,
                &mut high,
                0,
            )
        };
        current
    }

    pub(crate) struct ReaderSample<'a>(&'a Connection, i32);

    impl<'a> ReaderSample<'a> {
        pub(crate) fn start(conn: &'a Connection) -> Option<Self> {
            // The writer has its own trace and must not be re-instrumented.
            let db = unsafe { conn.handle() };
            if unsafe { ffi::sqlite3_db_readonly(db, c"main".as_ptr()) } != 1 {
                return None;
            }
            let first = MEASURING.with_borrow_mut(|state| {
                state
                    .as_mut()
                    .map(|state| state.readers.insert(db as usize))
            })?;
            if first {
                unsafe { ffi::sqlite3_db_release_memory(db) };
            }
            let before = misses(conn);
            unsafe {
                ffi::sqlite3_trace_v2(
                    db,
                    ffi::SQLITE_TRACE_STMT as u32,
                    Some(trace),
                    std::ptr::null_mut(),
                )
            };
            Some(Self(conn, before))
        }
    }

    impl Drop for ReaderSample<'_> {
        fn drop(&mut self) {
            unsafe { ffi::sqlite3_trace_v2(self.0.handle(), 0, None, std::ptr::null_mut()) };
            let pages = misses(self.0).wrapping_sub(self.1) as u32 as usize;
            MEASURING.with_borrow_mut(|state| {
                if let Some(state) = state {
                    state.cost.pages += pages;
                }
            });
        }
    }
}

#[cfg(feature = "test-support")]
pub(crate) use pooled::ReaderSample;
#[cfg(feature = "test-support")]
pub use pooled::{measure_pooled_reads_for_test, PooledReadCost};
