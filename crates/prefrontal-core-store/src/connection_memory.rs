//! What each open SQLite connection of the store keeps in memory.
//!
//! The pooled readers live inside `cortexkit-store`, which hands them out for a
//! read but does not list them. Every connection to `store.db` and `archive.db`
//! passes through [`crate::statement_cache::configure_statement_cache`] when it
//! opens, so it registers itself there and leaves the list when it closes.
//!
//! A connection's numbers may only be read while no statement runs on it.
//! SQLite's own mutex guards the connections opened in serialized mode, and it
//! can be tried without waiting. The writer is opened without that mutex: only
//! its owner knows when it is free, and measures it itself.

use std::ffi::c_int;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError, TryLockError};

use rusqlite::{ffi, functions::FunctionFlags, Connection};
use serde::Serialize;

use crate::{AlfonsoCoreStore, CoreConnection};

/// One open connection. Without the numbers it was busy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ConnectionMemory {
    /// The database file's name.
    pub database: String,
    pub role: &'static str,
    pub busy: bool,
    #[serde(flatten)]
    pub used: Option<ConnectionBytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ConnectionBytes {
    pub page_cache: u64,
    pub schema: u64,
    pub statements: u64,
    /// Prepared statements the connection holds; between two reads these are
    /// the cached ones.
    pub cached_statements: usize,
}

impl ConnectionBytes {
    /// The three categories together. SQLite allocates a little more than these,
    /// and its process-wide counter can't say how much: core builds it without
    /// that counter, because counting takes a lock on every allocation.
    pub fn total(&self) -> u64 {
        self.page_cache + self.schema + self.statements
    }

    /// # Safety
    /// `handle` is an open connection that no other thread uses meanwhile.
    unsafe fn of(handle: *mut ffi::sqlite3) -> Self {
        let status = |counter: c_int| {
            let (mut current, mut highest) = (0, 0);
            // SAFETY: the caller vouches for the handle, both outputs outlive the
            // call, and the last argument leaves the counter's highest value alone.
            unsafe { ffi::sqlite3_db_status(handle, counter, &mut current, &mut highest, 0) };
            u64::try_from(current).unwrap_or(0)
        };
        Self {
            page_cache: status(ffi::SQLITE_DBSTATUS_CACHE_USED),
            schema: status(ffi::SQLITE_DBSTATUS_SCHEMA_USED),
            statements: status(ffi::SQLITE_DBSTATUS_STMT_USED),
            // SAFETY: the caller vouches for the handle.
            cached_statements: unsafe { crate::statement_cache::count_statements(handle) },
        }
    }
}

/// What a listed connection answered.
enum Reading {
    Bytes(ConnectionBytes),
    Busy,
    /// Opened without SQLite's mutex, so only its owner knows when it is free.
    OwnerOnly,
}

struct OpenConnection {
    id: u64,
    path: String,
    role: &'static str,
    /// Valid while the entry is listed: closing a connection drops its
    /// [`Listed`] value, which waits for the list, before the handle is freed.
    handle: Handle,
}

struct Handle(*mut ffi::sqlite3);
// SAFETY: the pointer is only used while the connection's own mutex is held.
unsafe impl Send for Handle {}

static OPEN: Mutex<Vec<OpenConnection>> = Mutex::new(Vec::new());
static NEXT: AtomicU64 = AtomicU64::new(0);

/// Owned by the connection itself, so it is dropped when the connection closes.
struct Listed(u64);

impl Drop for Listed {
    fn drop(&mut self) {
        let mut open = OPEN.lock().unwrap_or_else(PoisonError::into_inner);
        open.retain(|entry| entry.id != self.0);
    }
}

/// List `conn` until it closes. A connection without a file is not listed.
pub(crate) fn register(conn: &Connection) -> rusqlite::Result<()> {
    let Some(path) = conn.path().filter(|path| !path.is_empty()) else {
        return Ok(());
    };
    let path = path.to_owned();
    let role = if conn.is_readonly("main")? {
        "reader"
    } else {
        "writer"
    };
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    // SAFETY: only the pointer value is kept; its use is guarded as described
    // on `OpenConnection::handle`.
    let handle = Handle(unsafe { conn.handle() });
    OPEN.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(OpenConnection {
            id,
            path,
            role,
            handle,
        });
    // SQLite drops a connection's functions when it closes the connection, and
    // nothing else reports that moment for a pooled reader.
    let listed = Listed(id);
    conn.create_scalar_function(
        "prefrontal_connection_id",
        0,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DIRECTONLY,
        move |_| {
            // Naming the whole value moves it into the function, not just its id.
            let listed: &Listed = &listed;
            Ok(listed.0 as i64)
        },
    )
}

/// Read the listed connection `id`, or `None` once it closed.
fn measure(id: u64) -> Option<Reading> {
    // The list stays locked while the handle is in use, so the connection cannot
    // finish closing. The second lock is only tried, never waited for.
    let open = OPEN.lock().unwrap_or_else(PoisonError::into_inner);
    let handle = open.iter().find(|entry| entry.id == id)?.handle.0;
    // SAFETY: the entry is listed, so the handle is valid (see
    // `OpenConnection::handle`).
    let mutex = unsafe { ffi::sqlite3_db_mutex(handle) };
    if mutex.is_null() {
        return Some(Reading::OwnerOnly);
    }
    // SAFETY: the mutex belongs to a connection that is still open.
    if unsafe { ffi::sqlite3_mutex_try(mutex) } != ffi::SQLITE_OK {
        return Some(Reading::Busy);
    }
    // SAFETY: the handle is valid and this thread holds its mutex.
    let bytes = unsafe { ConnectionBytes::of(handle) };
    // SAFETY: this thread took the mutex above.
    unsafe { ffi::sqlite3_mutex_leave(mutex) };
    Some(Reading::Bytes(bytes))
}

/// The file a store's connection has open, or `None` for a store in memory.
pub(crate) fn file_of(store: &CoreConnection) -> Option<String> {
    let path = |conn: &Connection| {
        conn.path()
            .filter(|path| !path.is_empty())
            .map(str::to_owned)
    };
    match store {
        CoreConnection::ReadWrite(store) => store.with_conn(|conn| Ok(path(conn))).ok().flatten(),
        CoreConnection::ReadOnly(connection) => {
            path(&connection.lock().unwrap_or_else(PoisonError::into_inner))
        }
    }
}

impl AlfonsoCoreStore {
    /// One row per open connection to this store's `store.db` and `archive.db`.
    /// Nothing here waits: a connection in use is listed as busy.
    pub fn connection_memory(&self) -> Vec<ConnectionMemory> {
        let row = |database: String, role, used: Option<ConnectionBytes>| ConnectionMemory {
            database,
            role,
            busy: used.is_none(),
            used,
        };
        let Some(path) = self.scan_path.get().cloned().flatten() else {
            // A store in memory has one connection for reads and writes.
            return vec![row("memory".into(), "writer", self.writer_bytes())];
        };
        let path = std::path::PathBuf::from(path);
        let archive = path.with_file_name("archive.db");
        let listed: Vec<(u64, std::path::PathBuf, &'static str)> = OPEN
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|entry| (entry.id, entry.path.clone().into(), entry.role))
            .filter(|(_, file, _)| *file == path || *file == archive)
            .collect();
        listed
            .into_iter()
            .filter_map(|(id, file, role)| {
                let used = match measure(id)? {
                    Reading::Bytes(bytes) => Some(bytes),
                    Reading::Busy => None,
                    Reading::OwnerOnly => self.writer_bytes(),
                };
                let name = file.file_name().unwrap_or_default().to_string_lossy();
                Some(row(name.into_owned(), role, used))
            })
            .collect()
    }

    /// The writer's numbers, or `None` while it is in use. Every use of the
    /// writer after start-up takes `write_ledger_gate` first, so whoever holds
    /// the gate finds the connection free.
    fn writer_bytes(&self) -> Option<ConnectionBytes> {
        let _gate = match self.write_ledger_gate.try_lock() {
            Ok(gate) => gate,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        match &self.store {
            CoreConnection::ReadWrite(store) => store
                // SAFETY: the store lends the connection to this closure only.
                .with_conn(|conn| Ok(unsafe { ConnectionBytes::of(conn.handle()) }))
                .ok(),
            CoreConnection::ReadOnly(connection) => {
                let connection = connection.try_lock().ok()?;
                // SAFETY: the lock keeps every other user of the connection out.
                Some(unsafe { ConnectionBytes::of(connection.handle()) })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(scratch: &crate::ScratchDir) -> AlfonsoCoreStore {
        let path = scratch.path().join("store.db");
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "connection-memory",
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    fn rows<'a>(
        rows: &'a [ConnectionMemory],
        database: &str,
        role: &str,
    ) -> Vec<&'a ConnectionMemory> {
        rows.iter()
            .filter(|row| row.database == database && row.role == role)
            .collect()
    }

    #[test]
    fn each_open_connection_reports_its_pages_schema_and_statements() {
        let scratch = crate::ScratchDir::new("connection-memory");
        let store = store(&scratch);
        store
            .with_read(|conn| {
                conn.prepare_cached("SELECT count(*) FROM rooms")?
                    .query_row([], |_| Ok(()))
            })
            .unwrap();
        let all = store.connection_memory();
        let readers = rows(&all, "store.db", "reader");
        assert!(!readers.is_empty(), "{all:?}");
        for row in readers.into_iter().chain(rows(&all, "store.db", "writer")) {
            assert!(!row.busy, "{row:?}");
        }
        let reader = rows(&all, "store.db", "reader")
            .iter()
            .filter_map(|row| row.used)
            .max_by_key(|used| used.cached_statements)
            .unwrap();
        assert!(reader.cached_statements >= 1, "{reader:?}");
        assert!(reader.page_cache > 0 && reader.schema > 0 && reader.statements > 0);
        assert!(
            all.iter().any(|row| row.database == "archive.db"),
            "{all:?}"
        );

        let path = scratch.path().join("store.db");
        let listed = || {
            let open = OPEN.lock().unwrap_or_else(PoisonError::into_inner);
            open.iter()
                .filter(|entry| std::path::Path::new(&entry.path).ends_with("store.db"))
                .filter(|entry| {
                    entry
                        .path
                        .contains(&*scratch.path().file_name().unwrap().to_string_lossy())
                })
                .count()
        };
        assert!(path.exists() && listed() > 0);
        drop(store);
        assert_eq!(listed(), 0, "a closed connection must leave the list");
    }

    #[test]
    fn a_connection_in_use_is_listed_as_busy_without_waiting_for_it() {
        let scratch = crate::ScratchDir::new("connection-memory-busy");
        let store = store(&scratch);
        // Open a reader, so there is one that isn't busy later on.
        store.with_read(|_| Ok(())).unwrap();

        let started = std::time::Instant::now();
        let while_writing = store.with_conn(|_| Ok(store.connection_memory())).unwrap();
        let writer = rows(&while_writing, "store.db", "writer")[0];
        assert!(writer.busy && writer.used.is_none(), "{writer:?}");

        let while_reading = store
            .with_read(|conn| {
                // SQLite holds this mutex for as long as a statement runs.
                // SAFETY: the connection is open and belongs to this thread.
                let mutex = unsafe { ffi::sqlite3_db_mutex(conn.handle()) };
                assert!(!mutex.is_null(), "readers must be opened with a mutex");
                // SAFETY: entered and left on this thread, around the report.
                unsafe { ffi::sqlite3_mutex_enter(mutex) };
                let rows = std::thread::scope(|scope| {
                    scope.spawn(|| store.connection_memory()).join().unwrap()
                });
                // SAFETY: this thread entered the mutex above.
                unsafe { ffi::sqlite3_mutex_leave(mutex) };
                Ok(rows)
            })
            .unwrap();
        let readers = rows(&while_reading, "store.db", "reader");
        assert!(readers.iter().any(|row| row.busy), "{while_reading:?}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(
            serde_json::to_value(readers.iter().find(|row| row.busy).unwrap()).unwrap(),
            serde_json::json!({"database": "store.db", "role": "reader", "busy": true})
        );
    }
}
