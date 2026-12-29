//! Prepared-statement reuse on the store's connections.
//!
//! Compiling SQL against this schema is expensive: it has hundreds of tables,
//! views and triggers, and the `agent` view expands into a join. rusqlite keeps
//! only 16 cached statements per connection by default, fewer than the store's
//! hot reads and writes use, so every connection gets a larger cache.
//!
//! The query planner stability guarantee (QPSG) keeps SQLite from inspecting
//! bound values to choose a plan. Without it, rusqlite clearing the bindings on
//! cache return can expire the compiled statement. Unary plus on parameters is
//! no longer needed to prevent that. If a query needs a partial index, spell
//! out the predicate that makes the index eligible rather than relying on a
//! parameter's value to match it.

use rusqlite::{config::DbConfig, Connection};

use crate::CoreStoreError;

/// Cached statements kept per connection (the writer and each pooled reader).
pub(crate) const STATEMENT_CACHE_CAPACITY: usize = 256;

pub(crate) fn configure_statement_cache(conn: &Connection) -> rusqlite::Result<()> {
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
    crate::ask::list::register_search_function(conn)?;
    crate::connection_memory::register(conn)
}

/// Configure the writer and every pooled reader before the first read opens
/// a pooled connection.
pub(crate) fn size_statement_caches(
    store: &cortexkit_store::SqliteStore,
) -> Result<(), CoreStoreError> {
    store
        .set_reader_init(|conn| configure_statement_cache(conn))
        .map_err(|error| CoreStoreError::new(error.to_string()))?;
    store
        .with_conn(configure_statement_cache)
        .map_err(|error| CoreStoreError::new(error.to_string()))
}

/// Statements `conn` currently holds, cached ones included.
#[cfg(test)]
pub(crate) fn live_statements(conn: &Connection) -> usize {
    // SAFETY: the borrowed connection is open and used by this thread.
    unsafe { count_statements(conn.handle()) }
}

/// Statements an open connection currently holds, cached ones included.
///
/// # Safety
/// `handle` is an open connection that no other thread uses meanwhile.
pub(crate) unsafe fn count_statements(handle: *mut rusqlite::ffi::sqlite3) -> usize {
    let mut count = 0;
    let mut statement = std::ptr::null_mut();
    loop {
        // SAFETY: the caller vouches for the handle, and `statement` is either null
        // or a statement SQLite returned for this connection on the previous turn.
        statement = unsafe { rusqlite::ffi::sqlite3_next_stmt(handle, statement) };
        if statement.is_null() {
            return count;
        }
        count += 1;
    }
}

/// How many times SQLite recompiled the statements `conn` currently holds
/// because they had expired (`SQLITE_STMTSTATUS_REPREPARE`), summed over them.
#[cfg(test)]
pub(crate) fn statement_reprepares(conn: &Connection) -> i64 {
    let mut total = 0;
    let mut statement = std::ptr::null_mut();
    loop {
        // SAFETY: as in `live_statements`; reading a counter does not reset it.
        statement = unsafe { rusqlite::ffi::sqlite3_next_stmt(conn.handle(), statement) };
        if statement.is_null() {
            return total;
        }
        total += i64::from(unsafe {
            rusqlite::ffi::sqlite3_stmt_status(
                statement,
                rusqlite::ffi::SQLITE_STMTSTATUS_REPREPARE,
                0,
            )
        });
    }
}

#[cfg(test)]
#[path = "statement_cache_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "statement_cache_census_tests.rs"]
mod census_tests;
