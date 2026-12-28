//! Counts bytes written by SQLite WAL commits and checkpoint copies. SQLite
//! operations and types stay in the store crate, not the wire/module crate.
use crate::{AlfonsoCoreStore, CoreConnection, CoreStoreError};
use prefrontal_core::write_ledger::{
    self as ledger, Census, Counter, ProcessIo, Registry, Row, MINUTE_MS, RETENTION_MS,
};
use rusqlite::{params, Connection, TransactionBehavior};
use std::collections::{BTreeMap, HashSet};
use std::ffi::{c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

thread_local! {
    static OPENING_SITE: std::cell::Cell<&'static str> = const { std::cell::Cell::new("connection_setup") };
}

pub(crate) fn with_site<F, T>(f: impl FnOnce() -> T) -> T {
    with_named_site(std::any::type_name::<F>(), f)
}

pub(crate) fn with_named_site<T>(name: &'static str, f: impl FnOnce() -> T) -> T {
    struct Restore(&'static str);
    impl Drop for Restore {
        fn drop(&mut self) {
            OPENING_SITE.with(|site| site.set(self.0));
        }
    }
    let _restore = Restore(OPENING_SITE.with(|site| site.replace(name)));
    f()
}

#[derive(Default)]
struct CounterCache {
    last: Option<(bool, String, Counter)>,
    #[cfg(test)]
    registrations: usize,
}

impl CounterCache {
    fn counter(&mut self, site: &str) -> Counter {
        ledger::with_current_store_label(|label| {
            let label = label.filter(|label| !label.is_empty());
            let key = label.unwrap_or(site);
            let unlabelled = label.is_none();
            if let Some((old_unlabelled, cached, counter)) = &self.last {
                if *old_unlabelled == unlabelled && cached == key {
                    return counter.clone();
                }
            }
            // Closure type names contain code locations, never caller data. Keep
            // the function end of long paths and bound the resulting label size.
            let name = if unlabelled {
                let site = key.trim_end_matches("::{{closure}}");
                let start = site.char_indices().rev().nth(159).map_or(0, |(i, _)| i);
                format!("unlabelled:{}", &site[start..])
            } else {
                key.to_owned()
            };
            let counter = registry().register_store(Some(&name));
            self.last = Some((unlabelled, key.to_owned(), counter.clone()));
            #[cfg(test)]
            {
                self.registrations += 1;
            }
            counter
        })
    }
}

/// Shared page size and retained last-label counter; no SQL on warmed reads.
#[derive(Default)]
pub(crate) struct ReadLedger {
    page_size: std::sync::OnceLock<u64>,
    counter: Mutex<CounterCache>,
}

impl ReadLedger {
    pub(crate) fn start<'a, F>(&self, conn: &'a Connection) -> ReadSample<'a> {
        let page_size = *self.page_size.get_or_init(|| {
            conn.pragma_query_value(None, "page_size", |row| crate::sql_int::get(row, 0))
                .unwrap_or(4096)
        });
        let counter = self
            .counter
            .lock()
            .unwrap()
            .counter(std::any::type_name::<F>());
        ReadSample {
            conn,
            counter,
            page_size,
            misses: unsafe { cache_misses(conn.handle()) },
            #[cfg(feature = "test-support")]
            _measurement: crate::statement_count::ReaderSample::start(conn),
        }
    }
}

pub(crate) struct ReadSample<'a> {
    conn: &'a Connection,
    counter: Counter,
    page_size: u64,
    misses: i32,
    #[cfg(feature = "test-support")]
    _measurement: Option<crate::statement_count::ReaderSample<'a>>,
}

impl Drop for ReadSample<'_> {
    fn drop(&mut self) {
        let misses = unsafe { cache_misses(self.conn.handle()) }.wrapping_sub(self.misses) as u32;
        if misses != 0 {
            self.counter.credit_read(u64::from(misses) * self.page_size);
        }
    }
}

/// The registry this store's write accounting credits, folds and reports.
/// Production always uses the process-wide registry. Unit tests share one
/// process across parallel threads, and a fold acknowledges every pending row
/// of the registry it folds, so a test that reads pending rows or census
/// totals gives its thread a private registry with [`IsolatedRegistry`].
fn registry() -> &'static Registry {
    #[cfg(test)]
    if let Some(registry) = TEST_REGISTRY.with(std::cell::Cell::get) {
        return registry;
    }
    ledger::registry()
}

#[cfg(test)]
thread_local! {
    static TEST_REGISTRY: std::cell::Cell<Option<&'static Registry>> =
        const { std::cell::Cell::new(None) };
}

/// Routes this thread's store write accounting to a fresh registry that no
/// other test can fold, and restores the previous routing on drop. SQLite
/// callbacks and `AlfonsoCoreStore` folds run on the calling thread, so a
/// test that keeps its store work on its own thread sees only its own rows.
#[cfg(test)]
pub(crate) struct IsolatedRegistry {
    pub(crate) registry: &'static Registry,
    previous: Option<&'static Registry>,
}

#[cfg(test)]
impl IsolatedRegistry {
    pub(crate) fn install() -> Self {
        // Leaked so the SQLite hook and `fold` can borrow it as 'static, like
        // the process-wide registry; one small map per test is negligible.
        let registry: &'static Registry = Box::leak(Box::default());
        let previous = TEST_REGISTRY.with(|cell| cell.replace(Some(registry)));
        Self { registry, previous }
    }
}

#[cfg(test)]
impl Drop for IsolatedRegistry {
    fn drop(&mut self) {
        TEST_REGISTRY.with(|cell| cell.set(self.previous));
    }
}

struct TransactionSample {
    counter: Counter,
    pages: i32,
    misses: i32,
    wal_end_frame: Option<u64>,
    finished: bool,
}

#[derive(Default)]
struct AccountingState {
    transaction: Option<TransactionSample>,
    cached_label: CounterCache,
    #[cfg(test)]
    registrations: usize,
}

// On Apple Silicon, a write dirties a whole 16 KiB VM page.
const WRITE_BLOCK_BYTES: u64 = 16_384;

pub(crate) struct WalState {
    page_size: u64,
    signal: Arc<CheckpointSignal>,
    _checkpointer: Option<Checkpointer>,
    accounting: Mutex<AccountingState>,
    #[cfg(feature = "test-support")]
    test_page_bytes: std::sync::atomic::AtomicU64,
}
impl WalState {
    unsafe fn drain_finished(
        &self,
        db: *mut rusqlite::ffi::sqlite3,
        accounting: &mut AccountingState,
    ) {
        if !accounting
            .transaction
            .as_ref()
            .is_some_and(|before| before.finished)
        {
            return;
        }
        let before = accounting.transaction.take().unwrap();
        let pages = unsafe { cache_writes(db, 1) }
            .saturating_sub(before.pages)
            .max(0) as u64;
        let page_bytes = pages * self.page_size;
        if pages > 0 {
            let (logical, physical) = if let Some(end) = before.wal_end_frame {
                // A WAL has a 32-byte header and each frame has a 24-byte header.
                // Count blocks touched by this commit, even if the previous commit
                // also touched its first block. The end frame is relative to the
                // current WAL generation, so WAL reuse needs no special case.
                let frame_bytes = self.page_size + 24;
                let first = (32 + end.saturating_sub(pages) * frame_bytes) / WRITE_BLOCK_BYTES;
                let last = (32 + end * frame_bytes - 1) / WRITE_BLOCK_BYTES;
                (page_bytes, (last - first + 1) * WRITE_BLOCK_BYTES)
            } else {
                // Without a WAL commit (e.g. a rollback), keep the page credit.
                (0, page_bytes)
            };
            before.counter.credit(logical, physical);
            #[cfg(feature = "test-support")]
            self.test_page_bytes
                .fetch_add(page_bytes, std::sync::atomic::Ordering::Relaxed);
        }
        let misses = unsafe { cache_misses(db) }.wrapping_sub(before.misses) as u32;
        if misses != 0 {
            before
                .counter
                .credit_read(u64::from(misses) * self.page_size);
        }
    }

    fn labelled_counter(&self, accounting: &mut AccountingState) -> Counter {
        let counter = OPENING_SITE.with(|site| accounting.cached_label.counter(site.get()));
        #[cfg(test)]
        {
            accounting.registrations = accounting.cached_label.registrations;
        }
        counter
    }
}

unsafe fn cache_misses(db: *mut rusqlite::ffi::sqlite3) -> i32 {
    #[cfg(test)]
    MISS_STATUS_CALLS.with(|calls| calls.set(calls.get() + 1));
    let mut pages = 0;
    let mut high = 0;
    unsafe {
        rusqlite::ffi::sqlite3_db_status(
            db,
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut pages,
            &mut high,
            0,
        );
    }
    pages
}

#[cfg(test)]
thread_local! {
    static MISS_STATUS_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

unsafe fn cache_writes(db: *mut rusqlite::ffi::sqlite3, reset: i32) -> i32 {
    let mut pages = 0;
    let mut high = 0;
    unsafe {
        rusqlite::ffi::sqlite3_db_status(
            db,
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
            &mut pages,
            &mut high,
            reset,
        );
    }
    pages
}

#[cfg(test)]
pub(crate) fn wal_frames_written<E>(
    frames: impl Fn() -> u64,
    write: impl FnOnce() -> Result<(), E>,
) -> Result<u64, E> {
    let before = frames();
    write()?;
    Ok(frames() - before)
}

/// SQLite counts pages written by this connection, not frames already in the WAL.
/// Sample within the writer closure, before the store drains the counter.
#[cfg(test)]
pub(crate) fn connection_wal_frames(conn: &Connection) -> u64 {
    unsafe { cache_writes(conn.handle(), 0) }
        .try_into()
        .unwrap()
}

unsafe extern "C" fn transaction_trace(
    event: u32,
    context: *mut c_void,
    statement: *mut c_void,
    _detail: *mut c_void,
) -> c_int {
    let state = unsafe { &*context.cast::<WalState>() };
    let db = unsafe { rusqlite::ffi::sqlite3_db_handle(statement.cast()) };
    let mut accounting = state.accounting.lock().unwrap();
    if event == rusqlite::ffi::SQLITE_TRACE_STMT as u32 {
        unsafe {
            state.drain_finished(db, &mut accounting);
        }
        if accounting.transaction.is_some() {
            return 0;
        }
        // SQLITE_TRACE_STMT runs before BEGIN or an autocommit statement executes.
        // Capture the opening label once so a later nested scope cannot redirect
        // the transaction's page credits at COMMIT or ROLLBACK.
        let counter = state.labelled_counter(&mut accounting);
        accounting.transaction = Some(TransactionSample {
            counter,
            pages: unsafe { cache_writes(db, 0) },
            misses: unsafe { cache_misses(db) },
            wal_end_frame: None,
            finished: false,
        });
    } else if event == rusqlite::ffi::SQLITE_TRACE_PROFILE as u32
        && unsafe { rusqlite::ffi::sqlite3_get_autocommit(db) } != 0
    {
        if let Some(before) = accounting.transaction.as_mut() {
            // SQLite increments the final cache-write count after this PROFILE
            // callback. The next SQLITE_TRACE_STMT or sample() after with_conn
            // returns drains it, preserving the opening label for the last page.
            before.finished = true;
        }
    }
    0
}
unsafe extern "C" fn wal_hook(
    context: *mut c_void,
    _db: *mut rusqlite::ffi::sqlite3,
    _name: *const c_char,
    frames: c_int,
) -> c_int {
    let state = unsafe { &*context.cast::<WalState>() };
    if frames > 0 {
        if let Some(transaction) = state.accounting.lock().unwrap().transaction.as_mut() {
            transaction.wal_end_frame = Some(frames as u64);
        }
    }
    state.signal.committed(frames);
    // Preserve SQLite's default policy: a busy passive checkpoint cannot fail a commit.
    rusqlite::ffi::SQLITE_OK
}

pub(crate) fn install(conn: &Connection, counter: Counter) -> rusqlite::Result<Arc<WalState>> {
    install_inner(conn, counter, true)
}

fn install_inner(
    conn: &Connection,
    counter: Counter,
    background: bool,
) -> rusqlite::Result<Arc<WalState>> {
    sample_untracked(conn, &counter);
    let page_size = conn.pragma_query_value(None, "page_size", |r| crate::sql_int::get(r, 0))?;
    let (signal, receiver) = CheckpointSignal::new();
    let signal = Arc::new(signal);
    let checkpointer = conn
        .path()
        .filter(|path| background && !path.is_empty())
        .map(|path| {
            Checkpointer::start(
                std::path::Path::new(path),
                registry().register_store(Some("checkpoint")),
                signal.clone(),
                receiver,
            )
        })
        .transpose()?;
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    // After a checkpoint resets the log, trim the file back to this size so
    // one burst of writes doesn't leave a gigabyte-sized WAL file behind.
    conn.pragma_update(None, "journal_size_limit", WAL_WARNING_BYTES as i64)?;
    let state = Arc::new(WalState {
        page_size,
        signal,
        _checkpointer: checkpointer,
        accounting: Mutex::new(AccountingState::default()),
        #[cfg(feature = "test-support")]
        test_page_bytes: std::sync::atomic::AtomicU64::new(0),
    });
    let context = Arc::as_ptr(&state).cast_mut().cast();
    // SQLite owns this closure until connection close. Its Arc keeps the hook
    // context at a stable address for the lifetime of the writing connection.
    let owned_by_connection = Arc::clone(&state);
    conn.create_scalar_function(
        "core_write_ledger_page_size",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |_| crate::sql_int::bind(owned_by_connection.page_size),
    )?;
    unsafe {
        rusqlite::ffi::sqlite3_wal_hook(conn.handle(), Some(wal_hook), context);
        rusqlite::ffi::sqlite3_trace_v2(
            conn.handle(),
            (rusqlite::ffi::SQLITE_TRACE_STMT | rusqlite::ffi::SQLITE_TRACE_PROFILE) as u32,
            Some(transaction_trace),
            context,
        );
    }
    Ok(state)
}

struct CheckpointSignal {
    frames: AtomicI32,
    dirty: AtomicBool,
    stop: AtomicBool,
    wake: std::sync::mpsc::SyncSender<()>,
    #[cfg(test)]
    progress: Mutex<CheckpointProgress>,
    #[cfg(test)]
    progress_changed: std::sync::Condvar,
}

impl CheckpointSignal {
    fn new() -> (Self, std::sync::mpsc::Receiver<()>) {
        let (wake, receiver) = std::sync::mpsc::sync_channel(1);
        let signal = Self {
            frames: AtomicI32::new(0),
            dirty: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            wake,
            #[cfg(test)]
            progress: Mutex::new(CheckpointProgress::default()),
            #[cfg(test)]
            progress_changed: std::sync::Condvar::new(),
        };
        (signal, receiver)
    }

    fn committed(&self, frames: i32) {
        self.frames.store(frames, Ordering::Relaxed);
        self.dirty.store(true, Ordering::Release);
        if frames >= CHECKPOINT_FRAMES {
            let _ = self.wake.try_send(());
        }
    }
}

#[cfg(test)]
#[derive(Default)]
struct CheckpointProgress {
    runs: u64,
    backfill: Option<(i32, i32)>,
}

// Let repeated writes to the same page coalesce for five minutes. At 75 frames/s
// the age bound fires before the size bound. Flush the WAL alone every dirty
// second to keep the Apple drive-cache durability window unchanged.
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(300);
const CHECKPOINT_FRAMES: i32 = 24_000;
const WAL_FLUSH_INTERVAL: Duration = Duration::from_secs(1);

struct CheckpointMaintenance {
    checkpoint: CheckpointConnection,
    page_size: u64,
    last_copy: Instant,
    next_attempt: Instant,
    next_flush: Instant,
    pending_copy: bool,
    pending_flush: bool,
    retry: bool,
    last_warning: Option<Instant>,
    last_flush_warning: Option<Instant>,
    #[cfg(test)]
    flushes: u64,
}

impl CheckpointMaintenance {
    fn new(checkpoint: CheckpointConnection, now: Instant) -> rusqlite::Result<Self> {
        let page_size = checkpoint
            .conn
            .pragma_query_value(None, "page_size", |r| crate::sql_int::get(r, 0))?;
        Ok(Self {
            checkpoint,
            page_size,
            last_copy: now,
            next_attempt: now,
            next_flush: now + WAL_FLUSH_INTERVAL,
            pending_copy: false,
            pending_flush: false,
            retry: false,
            last_warning: None,
            last_flush_warning: None,
            #[cfg(test)]
            flushes: 0,
        })
    }

    fn poll(&mut self, clock: impl Fn() -> Instant, signal: &CheckpointSignal) -> Instant {
        let now = clock();
        if signal.dirty.swap(false, Ordering::AcqRel) {
            self.pending_copy = true;
            self.pending_flush = true;
        }
        if now >= self.next_flush {
            self.next_flush = now + WAL_FLUSH_INTERVAL;
            if self.pending_flush {
                match flush_wal(&self.checkpoint.conn) {
                    Ok(()) => {
                        self.pending_flush = false;
                        #[cfg(test)]
                        {
                            self.flushes += 1;
                        }
                    }
                    Err(error) => {
                        if self
                            .last_flush_warning
                            .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60))
                        {
                            tracing::warn!(%error, "could not flush the store's write-ahead log");
                            self.last_flush_warning = Some(now);
                        }
                    }
                }
            }
        }

        let frames = signal.frames.load(Ordering::Relaxed);
        let copy_due = if self.retry || frames >= CHECKPOINT_FRAMES {
            self.next_attempt
        } else {
            (self.last_copy + CHECKPOINT_INTERVAL).max(self.next_attempt)
        };
        if (self.pending_copy || self.retry) && now >= copy_due {
            self.copy(clock, signal, frames);
        }

        if self.retry {
            self.next_attempt.min(self.next_flush)
        } else if self.pending_copy {
            copy_due.min(self.next_flush)
        } else {
            self.next_flush
        }
    }

    fn copy(&mut self, clock: impl Fn() -> Instant, signal: &CheckpointSignal, frames: i32) {
        // Tests can keep maintenance out while they set up or inspect the writer.
        #[cfg(test)]
        let mut progress = signal.progress.lock().unwrap();
        #[cfg(not(test))]
        let _ = signal;
        let result = passive_checkpoint(&self.checkpoint);
        #[cfg(test)]
        {
            progress.runs += 1;
            progress.backfill = result.as_ref().ok().copied();
            signal.progress_changed.notify_all();
        }
        let copied_pages = !self.checkpoint.blocks.lock().unwrap().is_empty();
        let now = clock();
        if copied_pages {
            self.last_copy = now;
        }
        self.pending_copy = false;
        // Coalesce threshold notifications while a large WAL can't be reset,
        // rather than running a PASSIVE checkpoint at commit rate.
        self.next_attempt = now + WAL_FLUSH_INTERVAL;
        let waiting_frames = match result {
            Ok((log, copied)) => {
                self.retry = log < 0 || copied < 0 || log > copied;
                log.max(0)
            }
            Err(_) => {
                self.retry = true;
                frames.max(0)
            }
        };
        // Use the live frame count, not the file length: SQLite can reuse a
        // WAL after a reset without shrinking the file.
        let wal_bytes = waiting_frames as u64 * self.page_size;
        if self.retry
            && !copied_pages
            && wal_bytes >= WAL_WARNING_BYTES
            && self
                .last_warning
                .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(60))
        {
            tracing::warn!(wal_bytes, frames,
                "The store's write-ahead log can't be checkpointed and keeps growing; a long-running read is probably holding it, and it shrinks once that read ends");
            self.last_warning = Some(now);
        }
    }
}

struct Checkpointer {
    signal: Arc<CheckpointSignal>,
    thread: Option<std::thread::JoinHandle<()>>,
    #[cfg(test)]
    checkpoint_fullfsync: i64,
}

impl Checkpointer {
    fn start(
        path: &std::path::Path,
        counter: Counter,
        signal: Arc<CheckpointSignal>,
        receiver: std::sync::mpsc::Receiver<()>,
    ) -> rusqlite::Result<Self> {
        let checkpoint = checkpoint_connection(path, counter)?;
        #[cfg(test)]
        let checkpoint_fullfsync =
            checkpoint
                .conn
                .pragma_query_value(None, "checkpoint_fullfsync", |r| r.get(0))?;
        let mut maintenance = CheckpointMaintenance::new(checkpoint, Instant::now())?;
        let worker_signal = signal.clone();
        let thread = std::thread::Builder::new()
            .name("core-wal-checkpoint".into())
            .spawn(move || {
                let mut wake_at = maintenance.next_flush;
                loop {
                    let _ =
                        receiver.recv_timeout(wake_at.saturating_duration_since(Instant::now()));
                    if worker_signal.stop.load(Ordering::Acquire) {
                        break;
                    }
                    wake_at = maintenance.poll(Instant::now, &worker_signal);
                }
            })
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        Ok(Self {
            signal,
            thread: Some(thread),
            #[cfg(test)]
            checkpoint_fullfsync,
        })
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        self.signal.stop.store(true, Ordering::Release);
        let _ = self.signal.wake.try_send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Waiting WAL content above this size is worth a warning, and the WAL file is
/// trimmed back to it after a reset.
const WAL_WARNING_BYTES: u64 = 128 * 1024 * 1024;

fn flush_wal(conn: &Connection) -> rusqlite::Result<()> {
    // Non-Apple writers already sync the WAL at commit. Exercise the same VFS
    // call in tests on Linux, where Unix SQLite uses fdatasync instead.
    if !cfg!(any(target_vendor = "apple", test)) {
        return Ok(());
    }
    let mut file: *mut rusqlite::ffi::sqlite3_file = std::ptr::null_mut();
    // SAFETY: This connection opened its WAL when it was made. SQLite
    // owns the returned file and methods; the maintenance thread is the only
    // caller on this connection, and never retains the pointer across calls.
    let rc = unsafe {
        let rc = rusqlite::ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            rusqlite::ffi::SQLITE_FCNTL_JOURNAL_POINTER,
            (&mut file as *mut *mut rusqlite::ffi::sqlite3_file).cast(),
        );
        if rc != rusqlite::ffi::SQLITE_OK {
            rc
        } else if let Some(sync) = file
            .as_ref()
            .and_then(|file| file.pMethods.as_ref())
            .and_then(|methods| methods.xSync)
        {
            // SQLite's Apple VFS translates FULL into F_FULLFSYNC, as it does
            // for checkpoint_fullfsync, without copying any pages here.
            sync(file, rusqlite::ffi::SQLITE_SYNC_FULL)
        } else {
            rusqlite::ffi::SQLITE_IOERR_FSYNC
        }
    };
    if rc == rusqlite::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rc),
            None,
        ))
    }
}

fn passive_checkpoint(checkpoint: &CheckpointConnection) -> rusqlite::Result<(i32, i32)> {
    checkpoint.blocks.lock().unwrap().clear();
    let (mut frames, mut copied) = (0, 0);
    // The checkpoint pragma would read the whole schema first, which takes
    // milliseconds and megabytes that this connection has no other use for.
    // SAFETY: the handle is open, the name is a C string, and SQLite writes to
    // the two counters only during the call.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_wal_checkpoint_v2(
            checkpoint.conn.handle(),
            c"main".as_ptr(),
            rusqlite::ffi::SQLITE_CHECKPOINT_PASSIVE,
            &mut frames,
            &mut copied,
        )
    };
    if rc != rusqlite::ffi::SQLITE_OK {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rc),
            None,
        ));
    }
    Ok((frames, copied))
}

// A checkpoint's returned backfill count is cumulative within a WAL generation,
// not bytes written by that call. Concurrent writers can restart the WAL before
// the caller observes those counts. Count successful database-file writes on
// the maintenance connection instead: no generation race or double credit, and
// superseded WAL frames that SQLite skips are not counted as page copies.
// Count a block only once per checkpoint even when several copied pages share it.
type CheckpointBlocks = Arc<Mutex<HashSet<u64>>>;

#[repr(C)]
struct CheckpointIo {
    methods: rusqlite::ffi::sqlite3_io_methods,
    original: *const rusqlite::ffi::sqlite3_io_methods,
    counter: Counter,
    blocks: CheckpointBlocks,
}

unsafe extern "C" fn checkpoint_write(
    file: *mut rusqlite::ffi::sqlite3_file,
    data: *const c_void,
    amount: c_int,
    offset: i64,
) -> c_int {
    let io = unsafe { &*((*file).pMethods.cast::<CheckpointIo>()) };
    let rc = unsafe { ((*io.original).xWrite.unwrap())(file, data, amount, offset) };
    if rc == rusqlite::ffi::SQLITE_OK && amount > 0 {
        let first = offset as u64 / WRITE_BLOCK_BYTES;
        let last = (offset as u64 + amount as u64 - 1) / WRITE_BLOCK_BYTES;
        let mut blocks = io.blocks.lock().unwrap();
        let new_blocks = (first..=last).filter(|block| blocks.insert(*block)).count();
        if new_blocks > 0 {
            io.counter.credit(0, new_blocks as u64 * WRITE_BLOCK_BYTES);
        }
    }
    rc
}

unsafe extern "C" fn checkpoint_close(file: *mut rusqlite::ffi::sqlite3_file) -> c_int {
    let io = unsafe { Box::from_raw((*file).pMethods.cast_mut().cast::<CheckpointIo>()) };
    unsafe {
        (*file).pMethods = io.original;
        ((*io.original).xClose.unwrap())(file)
    }
}

#[repr(C)]
struct CheckpointVfs {
    vfs: rusqlite::ffi::sqlite3_vfs,
    original: *mut rusqlite::ffi::sqlite3_vfs,
}

thread_local! {
    static CHECKPOINT_ACCOUNTING: std::cell::RefCell<Option<(Counter, CheckpointBlocks)>> = const { std::cell::RefCell::new(None) };
}

unsafe extern "C" fn checkpoint_open(
    vfs: *mut rusqlite::ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut rusqlite::ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let original = unsafe { (*(vfs.cast::<CheckpointVfs>())).original };
    let rc = unsafe { ((*original).xOpen.unwrap())(original, name, file, flags, out_flags) };
    if rc == rusqlite::ffi::SQLITE_OK && flags & rusqlite::ffi::SQLITE_OPEN_MAIN_DB != 0 {
        CHECKPOINT_ACCOUNTING.with(|accounting| {
            if let Some((counter, blocks)) = accounting.borrow().as_ref() {
                let original = unsafe { (*file).pMethods };
                let mut methods = unsafe { *original };
                methods.xWrite = Some(checkpoint_write);
                methods.xClose = Some(checkpoint_close);
                let io = Box::new(CheckpointIo {
                    methods,
                    original,
                    counter: counter.clone(),
                    blocks: blocks.clone(),
                });
                unsafe {
                    (*file).pMethods = Box::into_raw(io).cast();
                }
            }
        });
    }
    rc
}

struct CheckpointConnection {
    conn: Connection,
    blocks: CheckpointBlocks,
}

fn checkpoint_connection(
    path: &std::path::Path,
    counter: Counter,
) -> rusqlite::Result<CheckpointConnection> {
    static VFS: std::sync::OnceLock<c_int> = std::sync::OnceLock::new();
    let rc = *VFS.get_or_init(|| unsafe {
        let original = rusqlite::ffi::sqlite3_vfs_find(std::ptr::null());
        let mut vfs = *original;
        vfs.zName = c"prefrontal-checkpoint".as_ptr();
        vfs.pNext = std::ptr::null_mut();
        vfs.xOpen = Some(checkpoint_open);
        let wrapper = Box::into_raw(Box::new(CheckpointVfs { vfs, original }));
        // SQLite retains the VFS pointer for the life of the process.
        rusqlite::ffi::sqlite3_vfs_register(wrapper.cast(), 0)
    });
    if rc != rusqlite::ffi::SQLITE_OK {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rc),
            None,
        ));
    }
    let blocks = CheckpointBlocks::default();
    let previous = CHECKPOINT_ACCOUNTING.with(|slot| slot.replace(Some((counter, blocks.clone()))));
    let result = Connection::open_with_flags_and_vfs(
        path,
        // With SQLite's own mutex, so that `connection_memory` can read it.
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        "prefrontal-checkpoint",
    );
    CHECKPOINT_ACCOUNTING.with(|slot| slot.replace(previous));
    let conn = result?;
    crate::statement_cache::configure_statement_cache(&conn)?;
    conn.busy_timeout(Duration::ZERO)?;
    // The store's flush setting only reaches its writer. Set it here too so
    // checkpoints on this separate maintenance connection flush the drive cache.
    #[cfg(target_vendor = "apple")]
    conn.pragma_update(None, "checkpoint_fullfsync", true)?;
    conn.pragma_update(None, "journal_size_limit", WAL_WARNING_BYTES as i64)?;
    // A first read opens the WAL, which flushes and checkpoints need. This one
    // doesn't parse the schema.
    conn.query_row("PRAGMA schema_version", [], |_| Ok(()))?;
    Ok(CheckpointConnection { conn, blocks })
}
pub(crate) fn sample(conn: &Connection, state: &WalState) {
    // The writer callback has returned, so SQLite's final cache-write increment
    // is visible. Drain directly without preparing or executing another SELECT.
    let mut accounting = state.accounting.lock().unwrap();
    unsafe {
        state.drain_finished(conn.handle(), &mut accounting);
    }
}

fn sample_untracked(conn: &Connection, counter: &Counter) {
    let mut pages = 0;
    let mut highwater = 0;
    let rc = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
            &mut pages,
            &mut highwater,
            1,
        )
    };
    if rc == rusqlite::ffi::SQLITE_OK && pages > 0 {
        let size = conn
            .pragma_query_value(None, "page_size", |r| crate::sql_int::get::<u64>(r, 0))
            .unwrap_or(4096);
        counter.credit(0, pages as u64 * size);
    }
}

pub(crate) struct FoldState {
    baseline: Option<ProcessIo>,
}
impl Default for FoldState {
    fn default() -> Self {
        Self {
            baseline: ProcessIo::capture(),
        }
    }
}

fn fold(
    conn: &Connection,
    registry: &Registry,
    state: &mut FoldState,
    now: u64,
    process: Option<ProcessIo>,
) -> rusqlite::Result<()> {
    let rows = registry.pending();
    let minute = crate::sql_int::bind(now / MINUTE_MS * MINUTE_MS)?;
    let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    {
        let mut upsert = tx.prepare(
            "INSERT INTO write_ledger_minutes (minute, domain, scope_id, logical, physical, read_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(minute, domain, scope_id) DO UPDATE SET
                 logical=logical+excluded.logical, physical=physical+excluded.physical,
                 read_bytes=read_bytes+excluded.read_bytes",
        )?;
        for row in &rows {
            upsert.execute(params![
                minute,
                row.domain,
                row.scope_id,
                crate::sql_int::bind(row.logical_bytes)?,
                crate::sql_int::bind(row.physical_bytes)?,
                crate::sql_int::bind(row.read_bytes)?
            ])?;
        }
    }
    if let Some(delta) = process.zip(state.baseline).map(|(p, b)| p.delta(b)) {
        tx.execute("INSERT INTO write_ledger_process_minutes VALUES (?1, ?2, ?3) ON CONFLICT(minute) DO UPDATE SET read_bytes=read_bytes+excluded.read_bytes, written_bytes=written_bytes+excluded.written_bytes", params![minute, crate::sql_int::bind(delta.read_bytes)?, crate::sql_int::bind(delta.written_bytes)?])?;
    }
    tx.commit()?;
    registry.acknowledge(&rows);
    state.baseline = process;
    Ok(())
}

/// How many expired rows one transaction deletes. After a week without a pass
/// millions can be due, and no other write gets in while they are deleted.
const PRUNE_BATCH: usize = 5_000;

fn prune_cutoff(now: u64) -> rusqlite::Result<i64> {
    crate::sql_int::bind(now.saturating_sub(RETENTION_MS) / MINUTE_MS * MINUTE_MS)
}

/// Delete at most `limit` rows from before `cutoff`, the oldest first.
fn prune(conn: &Connection, cutoff: i64, limit: usize) -> rusqlite::Result<usize> {
    let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let mut deleted = 0;
    for sql in [
        "DELETE FROM write_ledger_minutes WHERE (minute, domain, scope_id) IN (
             SELECT minute, domain, scope_id FROM write_ledger_minutes
             WHERE minute < ?1 ORDER BY minute, domain, scope_id LIMIT ?2)",
        "DELETE FROM write_ledger_process_minutes WHERE minute IN (
             SELECT minute FROM write_ledger_process_minutes
             WHERE minute < ?1 ORDER BY minute LIMIT ?2)",
    ] {
        deleted += tx.execute(sql, params![cutoff, (limit - deleted) as i64])?;
    }
    tx.commit()?;
    Ok(deleted)
}

fn census(
    conn: &Connection,
    registry: &Registry,
    state: &FoldState,
    since: u64,
    scope: Option<&str>,
    now: u64,
    process: Option<ProcessIo>,
) -> rusqlite::Result<Census> {
    let mut totals = BTreeMap::<(String, String), (u64, u64, u64)>::new();
    let mut stmt = conn.prepare("SELECT domain, scope_id, SUM(logical), SUM(physical), SUM(read_bytes) FROM write_ledger_minutes WHERE minute >= ?1 AND minute <= ?2 GROUP BY domain, scope_id")?;
    for row in stmt.query_map(
        params![
            crate::sql_int::bind(since / MINUTE_MS * MINUTE_MS)?,
            crate::sql_int::bind(now)?
        ],
        |r| {
            Ok(Row {
                domain: r.get(0)?,
                scope_id: r.get(1)?,
                logical_bytes: crate::sql_int::get(r, 2)?,
                physical_bytes: crate::sql_int::get(r, 3)?,
                read_bytes: crate::sql_int::get(r, 4)?,
            })
        },
    )? {
        let row = row?;
        totals.insert(
            (row.domain, row.scope_id),
            (row.logical_bytes, row.physical_bytes, row.read_bytes),
        );
    }
    let pending_rows = registry.pending();
    for row in &pending_rows {
        let total = totals
            .entry((row.domain.clone(), row.scope_id.clone()))
            .or_default();
        total.0 += row.logical_bytes;
        total.1 += row.physical_bytes;
        total.2 += row.read_bytes;
    }
    let persisted = conn.query_row("SELECT COALESCE(SUM(read_bytes),0), COALESCE(SUM(written_bytes),0) FROM write_ledger_process_minutes WHERE minute >= ?1 AND minute <= ?2", params![crate::sql_int::bind(since / MINUTE_MS * MINUTE_MS)?, crate::sql_int::bind(now)?], |r| Ok(ProcessIo { read_bytes: crate::sql_int::get(r, 0)?, written_bytes: crate::sql_int::get(r, 1)? }))?;
    let pending_process = process.zip(state.baseline).map(|(p, b)| p.delta(b));
    let process = pending_process.map(|live| ProcessIo {
        read_bytes: persisted.read_bytes + live.read_bytes,
        written_bytes: persisted.written_bytes + live.written_bytes,
    });
    let all = totals.values().map(|(_, p, _)| p).sum();
    let all_reads = totals.values().map(|(_, _, r)| r).sum();
    let rows: Vec<_> = totals
        .into_iter()
        .filter(|((_, id), _)| scope.is_none_or(|scope| scope == id))
        .map(
            |((domain, scope_id), (logical_bytes, physical_bytes, read_bytes))| Row {
                domain,
                scope_id,
                logical_bytes,
                physical_bytes,
                read_bytes,
            },
        )
        .collect();
    let mut result = Census {
        since_ms: since,
        until_ms: now,
        scope_id: scope.map(str::to_owned),
        rows,
        process,
        attributed_physical_bytes: 0,
        unattributed_physical_bytes: None,
        attributed_read_bytes: all_reads,
        window_semantics: "fold_time_plus_pending: persisted rows are selected by fold minute (since_ms rounded down), NOT operation time; pending_rows are all unacknowledged process-lifetime credits, unfiltered by since_ms; pending_process is since the last successful fold, unfiltered by since_ms. Totals are NOT event-time windowed; use live_seconds for rates. read_bytes are SQLite cache-miss pages times page size, not OS physical reads".into(),
        pending_rows: pending_rows.into_iter().filter(|r| scope.is_none_or(|scope| r.scope_id == scope)).collect(),
        pending_process,
        unlabelled_sites: Vec::new(),
    };
    result.reconcile(all);
    result.rank_sites();
    Ok(result)
}

fn health_top_domains(
    conn: &Connection,
    registry: &Registry,
    now: u64,
) -> rusqlite::Result<String> {
    let since = now.saturating_sub(10 * MINUTE_MS) / MINUTE_MS * MINUTE_MS;
    let mut stmt = conn.prepare(
        "SELECT domain, SUM(physical) FROM write_ledger_minutes
         WHERE minute >= ?1 AND minute <= ?2 GROUP BY domain",
    )?;
    let mut by_domain = BTreeMap::<String, u64>::new();
    for row in stmt.query_map(
        params![crate::sql_int::bind(since)?, crate::sql_int::bind(now)?],
        |r| Ok((r.get(0)?, crate::sql_int::get(r, 1)?)),
    )? {
        let (domain, physical) = row?;
        #[cfg(test)]
        tests::pause_health_read();
        by_domain.insert(domain, physical);
    }
    for row in registry.pending() {
        *by_domain.entry(row.domain).or_default() += row.physical_bytes;
    }
    let mut top: Vec<_> = by_domain.into_iter().collect();
    // The stable sort preserves alphabetical domain order on ties.
    top.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
    Ok(top
        .into_iter()
        .take(3)
        .map(|(domain, bytes)| format!("{domain}={bytes}B"))
        .collect::<Vec<_>>()
        .join(" "))
}

impl AlfonsoCoreStore {
    /// A busy writer defers the fold without draining counters or changing the baseline.
    pub fn fold_write_ledger(&self) -> Result<bool, CoreStoreError> {
        ledger::with_store_label("diagnostics.fold", || self.fold_write_ledger_labelled())
    }

    /// Delete one batch of the rows that are older than a week. True when more
    /// can be due: the caller then pauses, so that other writes get their turn,
    /// and calls again.
    pub fn prune_write_ledger(&self) -> Result<bool, CoreStoreError> {
        ledger::with_store_label("diagnostics.prune", || {
            let now = ledger::now_ms();
            let due = self.with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM write_ledger_minutes WHERE minute < ?1)
                         OR EXISTS(SELECT 1 FROM write_ledger_process_minutes WHERE minute < ?1)",
                    [prune_cutoff(now)?],
                    |row| row.get::<_, bool>(0),
                )
            })?;
            if !due {
                return Ok(false);
            }
            let deleted = self.with_conn(|conn| prune(conn, prune_cutoff(now)?, PRUNE_BATCH))?;
            Ok(deleted >= PRUNE_BATCH)
        })
    }

    fn fold_write_ledger_labelled(&self) -> Result<bool, CoreStoreError> {
        let Ok(writer) = self.write_ledger_gate.try_lock() else {
            return Ok(false);
        };
        let CoreConnection::ReadWrite(store) = &self.store else {
            return Ok(false);
        };
        let Ok(mut state) = self.write_ledger_fold.try_lock() else {
            return Ok(false);
        };
        let folded = store
            .with_conn(|conn| {
                crate::request::writer_entered();
                if let Some(state) = &self.write_ledger_connection {
                    sample(conn, state);
                }
                conn.busy_timeout(std::time::Duration::ZERO)?;
                let result = fold(
                    conn,
                    registry(),
                    &mut state,
                    ledger::now_ms(),
                    ProcessIo::capture(),
                );
                let restore = conn.busy_timeout(std::time::Duration::from_secs(5));
                match result {
                    Err(rusqlite::Error::SqliteFailure(e, _))
                        if e.code == rusqlite::ErrorCode::DatabaseBusy
                            || e.code == rusqlite::ErrorCode::DatabaseLocked =>
                    {
                        restore?;
                        Ok(false)
                    }
                    Err(e) => {
                        restore?;
                        Err(e)
                    }
                    Ok(()) => {
                        if let Some(state) = &self.write_ledger_connection {
                            sample(conn, state);
                        }
                        self.change_feed().publish_committed(conn);
                        restore?;
                        Ok(true)
                    }
                }
            })
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        drop(writer);
        if folded {
            // Keep the fold lock through publication so no intervening fold can
            // change which pending credits belong with the reader's snapshot.
            let top =
                self.with_read(|conn| health_top_domains(conn, registry(), ledger::now_ms()))?;
            *self.write_ledger_top.lock().unwrap() = top;
        }
        Ok(folded)
    }
    /// Cumulative SQLite page bytes from this store's writer, before WAL block rounding.
    /// Test deltas remain valid when another store drains the process-wide ledger.
    #[cfg(feature = "test-support")]
    pub fn writer_page_bytes_for_test(&self) -> u64 {
        self.write_ledger_connection
            .as_ref()
            .expect("SQLite write accounting installed")
            .test_page_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Sample around a store API call, after the writer wrapper drains SQLite's counter.
    #[cfg(test)]
    pub(crate) fn writer_wal_frames_for_test(&self) -> u64 {
        let state = self
            .write_ledger_connection
            .as_ref()
            .expect("SQLite write accounting installed");
        self.writer_page_bytes_for_test() / state.page_size
    }

    /// Keep the background connection out of an explicit checkpoint and WAL inspection.
    #[cfg(test)]
    pub(crate) fn without_background_checkpoint_for_test<T>(&self, f: impl FnOnce() -> T) -> T {
        let state = self
            .write_ledger_connection
            .as_ref()
            .expect("SQLite write accounting installed");
        let _guard = state.signal.progress.lock().unwrap();
        f()
    }

    pub fn writes_census(&self, since: u64, scope: Option<&str>) -> Result<Census, CoreStoreError> {
        let state = self.write_ledger_fold.lock().unwrap();
        self.with_read(|conn| {
            census(
                conn,
                registry(),
                &state,
                since,
                scope,
                ledger::now_ms(),
                ProcessIo::capture(),
            )
        })
    }
    /// Precomputed during the minute fold; health never opens a store read.
    pub fn writes_top_snapshot(&self) -> String {
        self.write_ledger_top.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::write_ledger::Domain;

    thread_local! {
        static HEALTH_READ_BARRIER: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const {
            std::cell::Cell::new(None)
        };
    }

    pub(super) fn pause_health_read() {
        if let Some(wait) = HEALTH_READ_BARRIER.take() {
            wait();
        }
    }

    fn install(conn: &Connection, counter: Counter) -> rusqlite::Result<Arc<WalState>> {
        super::install_inner(conn, counter, false)
    }
    /// The ledger tables come from the baseline schema.
    fn connection() -> Connection {
        crate::baseline::test_connection()
    }
    #[test]
    fn every_domain_lands_in_census() {
        let conn = connection();
        let registry = Registry::default();
        let mut state = FoldState {
            baseline: Some(ProcessIo::default()),
        };
        for domain in Domain::ALL {
            registry.register(domain, "task").credit(17, 29);
        }
        fold(
            &conn,
            &registry,
            &mut state,
            MINUTE_MS,
            Some(ProcessIo::default()),
        )
        .unwrap();
        let report = census(
            &conn,
            &registry,
            &state,
            0,
            Some("task"),
            MINUTE_MS,
            Some(ProcessIo::default()),
        )
        .unwrap();
        assert_eq!(report.rows.len(), Domain::ALL.len());
        for domain in Domain::ALL {
            let row = report
                .rows
                .iter()
                .find(|r| r.domain == domain.as_str())
                .unwrap();
            assert_eq!((row.logical_bytes, row.physical_bytes), (17, 29));
        }
    }
    #[test]
    fn a_reset_wal_file_is_trimmed_back_to_the_warning_size() {
        // Without journal_size_limit, SQLite keeps the WAL file at its largest
        // size after a reset, so one burst of writes leaves it large for good.
        let scratch = crate::ScratchDir::new("write-ledger-wal-trim");
        let path = scratch.path().join("trim.db");
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        let registry = Registry::default();
        let state = install(&conn, registry.register(Domain::Store, "")).unwrap();
        let limit: i64 = conn
            .pragma_query_value(None, "journal_size_limit", |r| r.get(0))
            .unwrap();
        assert_eq!(limit as u64, WAL_WARNING_BYTES);
        conn.execute_batch("CREATE TABLE burst (data BLOB); PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM burst").unwrap();
        let checkpoint =
            checkpoint_connection(&path, registry.register_store(Some("copies"))).unwrap();
        let start = Instant::now();
        let mut maintenance = CheckpointMaintenance::new(checkpoint, start).unwrap();
        let chunk = vec![7u8; 1024 * 1024];
        let tx = conn.unchecked_transaction().unwrap();
        for _ in 0..(WAL_WARNING_BYTES / chunk.len() as u64 + 1) {
            tx.execute("INSERT INTO burst VALUES (?1)", [&chunk])
                .unwrap();
        }
        tx.commit().unwrap();
        let wal = std::path::PathBuf::from(format!("{}-wal", path.display()));
        assert!(
            std::fs::metadata(&wal).unwrap().len() > WAL_WARNING_BYTES,
            "the burst must outgrow the limit"
        );
        maintenance.poll(|| start, &state.signal);
        assert_eq!(
            maintenance.last_warning,
            Some(start),
            "a pinned WAL above the trim limit must warn"
        );
        reader.execute_batch("COMMIT").unwrap();
        maintenance.poll(|| start + Duration::from_secs(1), &state.signal);
        assert!(!maintenance.retry, "released WAL must be fully backfilled");
        // The next write restarts the log after the full checkpoint and trims the file.
        conn.execute("DELETE FROM burst", []).unwrap();
        assert!(std::fs::metadata(&wal).unwrap().len() <= WAL_WARNING_BYTES);
    }

    #[test]
    fn sqlite_page_and_wal_checkpoint_bytes_are_attributed() {
        let scratch = crate::ScratchDir::new("write-ledger-sqlite");
        let conn = Connection::open(scratch.path().join("pages.db")).unwrap();
        conn.pragma_update(None, "page_size", 4_096).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 1).unwrap();
        let isolated = IsolatedRegistry::install();
        let registry = isolated.registry;
        let counter = registry.register(Domain::Store, "");
        let state = install(&conn, counter.clone()).unwrap();
        let baseline = registry
            .pending()
            .iter()
            .map(|r| r.physical_bytes)
            .sum::<u64>();
        let database_bytes = std::fs::metadata(scratch.path().join("pages.db"))
            .unwrap()
            .len();
        conn.execute_batch("CREATE TABLE page_probe (data BLOB)")
            .unwrap();
        assert_eq!(
            std::fs::metadata(scratch.path().join("pages.db"))
                .unwrap()
                .len(),
            database_bytes,
            "threshold-crossing commit copied WAL pages into the database"
        );
        let written = unsafe { cache_writes(conn.handle(), 0) };
        assert_eq!(written, 2);
        sample(&conn, &state);
        assert_eq!(
            registry
                .pending()
                .iter()
                .map(|r| r.physical_bytes)
                .sum::<u64>()
                - baseline,
            16_384,
            "the threshold-crossing writer call must not checkpoint"
        );
        let checkpoint = checkpoint_connection(
            &scratch.path().join("pages.db"),
            registry.register_store(Some("checkpoint")),
        )
        .unwrap();
        passive_checkpoint(&checkpoint).unwrap();
        let rows = registry.pending();
        // Creating the table writes two pages to the log: the schema page that records
        // the table and the table's own first page. Only the separate maintenance
        // connection copies those two pages into the database file.
        assert_eq!(
            rows.iter()
                .find(|r| r.domain == "store:checkpoint")
                .unwrap()
                .physical_bytes,
            16_384,
            "both database pages are in the first 16 KiB block"
        );
        assert_eq!(
            rows.iter()
                .filter(|r| r.domain.starts_with("store:unlabelled:"))
                .map(|r| r.physical_bytes)
                .sum::<u64>(),
            16_384
        );
        conn.execute_batch("SELECT 1").unwrap();
        assert_eq!(registry.pending(), rows, "a later read cannot double count");
    }

    #[test]
    fn wal_commit_credit_counts_the_blocks_each_commit_touches() {
        let scratch = crate::ScratchDir::new("write-ledger-wal-span");
        let conn = Connection::open(scratch.join("pages.db")).unwrap();
        conn.execute_batch(
            "PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL",
        )
        .unwrap();
        let updates: Vec<_> = (0..16)
            .map(|table| {
                conn.execute_batch(&format!(
                    "CREATE TABLE page_{table}(value INTEGER); INSERT INTO page_{table} VALUES(0)"
                ))
                .unwrap();
                format!("UPDATE page_{table} SET value=?1")
            })
            .collect();
        let isolated = IsolatedRegistry::install();
        let registry = isolated.registry;
        let state = install(&conn, registry.register_store(None)).unwrap();

        // Each update touches one SQLite page. At 4,120 bytes per frame, the
        // commits walk across block boundaries and sometimes share a block.
        const COMMITS: usize = 200;
        for (frames, blocks) in [(1, 250), (2, 300), (16, 1_004)] {
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();
            let label = format!("wal.span.{frames}");
            let domain = format!("store:{label}");
            ledger::with_store_label(label, || {
                for value in 1..=COMMITS as i64 {
                    let tx = conn.unchecked_transaction().unwrap();
                    for update in &updates[..frames] {
                        tx.execute(update, [value]).unwrap();
                    }
                    tx.commit().unwrap();
                    assert_eq!(
                        state.signal.frames.load(Ordering::Relaxed) as usize,
                        value as usize * frames,
                        "the fixture must write exactly {frames} frames per commit"
                    );
                }
                sample(&conn, &state);
            });
            let row = registry
                .pending()
                .into_iter()
                .find(|row| row.domain == domain)
                .unwrap();
            assert_eq!(row.physical_bytes, blocks * 16_384, "{frames} frames");
            assert_eq!(row.logical_bytes, (COMMITS * frames * 4_096) as u64);
        }
    }

    #[test]
    fn checkpoint_credits_distinct_blocks_for_adjacent_and_scattered_pages() {
        let scratch = crate::ScratchDir::new("checkpoint-blocks");
        let path = scratch.join("pages.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0",
        )
        .unwrap();
        for i in 0..24 {
            conn.execute_batch(&format!(
                "CREATE TABLE page_{i}(value INTEGER); INSERT INTO page_{i} VALUES(0)"
            ))
            .unwrap();
        }
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let tables = conn
            .prepare("SELECT name FROM sqlite_schema WHERE rootpage IN (2, 3, 18)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            tables.len(),
            3,
            "the fixture needs two pages in block 0 and one in block 4"
        );

        let registry = Registry::default();
        let state = install(&conn, registry.register_store(Some("writer"))).unwrap();
        let checkpoint =
            checkpoint_connection(&path, registry.register_store(Some("checkpoint"))).unwrap();
        let start = Instant::now();
        let mut maintenance = CheckpointMaintenance::new(checkpoint, start).unwrap();
        for table in tables {
            conn.execute(&format!("UPDATE {table} SET value=1"), [])
                .unwrap();
        }
        maintenance.poll(|| start + CHECKPOINT_INTERVAL, &state.signal);
        assert_eq!(state.signal.progress.lock().unwrap().backfill, Some((3, 3)));
        assert_eq!(
            registry
                .pending()
                .iter()
                .find(|row| row.domain == "store:checkpoint")
                .unwrap()
                .physical_bytes,
            2 * 16_384,
            "three 4 KiB page copies touched two 16 KiB blocks"
        );
    }

    #[test]
    fn checkpoint_counts_only_actual_copies_across_pinned_readers_and_wal_reuse() {
        let scratch = crate::ScratchDir::new("checkpoint-copies");
        let path = scratch.path().join("pages.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE probe(value INTEGER); INSERT INTO probe VALUES(0); PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let registry = Registry::default();
        let counter = registry.register(Domain::Store, "checkpoint");
        let checkpoint = checkpoint_connection(&path, counter).unwrap();
        let total = || {
            registry
                .pending()
                .iter()
                .map(|r| r.physical_bytes)
                .sum::<u64>()
        };
        conn.execute("UPDATE probe SET value=1", []).unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM probe").unwrap();
        conn.execute("UPDATE probe SET value=2", []).unwrap();
        let (log, copied) = passive_checkpoint(&checkpoint).unwrap();
        assert!(log > copied);
        assert_eq!(total(), 0);
        passive_checkpoint(&checkpoint).unwrap();
        assert_eq!(total(), 0, "retrying pinned frames must not double credit");
        conn.execute("UPDATE probe SET value=3", []).unwrap();
        passive_checkpoint(&checkpoint).unwrap();
        assert_eq!(total(), 0);
        reader.execute_batch("COMMIT").unwrap();
        let (log, copied) = passive_checkpoint(&checkpoint).unwrap();
        assert_eq!(log, copied);
        assert_eq!(
            total(),
            16_384,
            "superseded versions of one page are copied once"
        );
        conn.execute("UPDATE probe SET value=4", []).unwrap();
        passive_checkpoint(&checkpoint).unwrap();
        assert_eq!(
            total(),
            2 * 16_384,
            "reusing the WAL starts a new copy count"
        );
    }

    #[test]
    fn live_rate_wal_flushes_each_second_and_copies_at_five_minute_intervals() {
        let scratch = crate::ScratchDir::new("checkpoint-age");
        let path = scratch.path().join("pages.db");
        let conn = checkpoint_probe(&path);
        let registry = Registry::default();
        let state = install(&conn, registry.register_store(Some("writer"))).unwrap();
        let checkpoint =
            checkpoint_connection(&path, registry.register_store(Some("copies"))).unwrap();
        let start = Instant::now();
        let mut maintenance = CheckpointMaintenance::new(checkpoint, start).unwrap();
        let copies = || {
            registry
                .pending()
                .iter()
                .find(|row| row.domain == "store:copies")
                .map_or(0, |row| row.physical_bytes)
        };
        let mut update = conn.prepare("UPDATE probe SET value=value+1").unwrap();
        for second in 1..=600 {
            // Replay a busy store, about 75 frames/s on a single hot page. The age
            // bound must win before the WAL reaches the frame bound.
            for _ in 0..(75 + u64::from(second % 5 < 2)) {
                update.execute([]).unwrap();
            }
            maintenance.poll(|| start + Duration::from_secs(second), &state.signal);
            assert_eq!(maintenance.flushes, second, "one WAL sync per dirty second");
            assert_eq!(state.signal.progress.lock().unwrap().runs, second / 300);
            assert_eq!(copies(), second / 300 * 16_384, "copy at second {second}");
        }
        assert_eq!(maintenance.last_warning, None);

        maintenance.poll(|| start + Duration::from_secs(601), &state.signal);
        assert_eq!(maintenance.flushes, 600, "no sync in a clean second");
        conn.execute("UPDATE probe SET value=value+1", []).unwrap();
        conn.execute_batch("PRAGMA wal_checkpoint(FULL)").unwrap();
        maintenance.poll(|| start + Duration::from_secs(899), &state.signal);
        assert_eq!(state.signal.progress.lock().unwrap().runs, 2);
        maintenance.poll(|| start + Duration::from_secs(900), &state.signal);
        assert_eq!(maintenance.flushes, 601);
        assert_eq!(state.signal.progress.lock().unwrap().runs, 3);
        assert_eq!(
            maintenance.last_copy,
            start + Duration::from_secs(600),
            "a checkpoint that finds the WAL already backfilled must not reset its age"
        );
    }

    #[test]
    fn background_retries_a_pinned_wal_after_the_reader_releases_it() {
        let scratch = crate::ScratchDir::new("checkpoint-retry");
        let path = scratch.path().join("pages.db");
        let conn = checkpoint_probe(&path);
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN; SELECT * FROM probe").unwrap();
        let registry = Registry::default();
        let state = install(&conn, registry.register(Domain::Store, "retry")).unwrap();
        let checkpoint =
            checkpoint_connection(&path, registry.register(Domain::Store, "copies")).unwrap();
        let start = Instant::now();
        let mut maintenance = CheckpointMaintenance::new(checkpoint, start).unwrap();
        conn.execute("UPDATE probe SET value=1", []).unwrap();
        let due = start + CHECKPOINT_INTERVAL;
        assert_eq!(
            maintenance.poll(|| due, &state.signal),
            due + Duration::from_secs(1)
        );
        assert_eq!(state.signal.progress.lock().unwrap().backfill, Some((1, 0)));
        assert_eq!(
            maintenance.last_copy, start,
            "a pinned reader prevented all copying"
        );
        reader.execute_batch("COMMIT").unwrap();
        maintenance.poll(|| due + Duration::from_millis(999), &state.signal);
        assert_eq!(state.signal.progress.lock().unwrap().runs, 1);
        maintenance.poll(|| due + Duration::from_secs(1), &state.signal);
        let progress = state.signal.progress.lock().unwrap();
        assert_eq!(
            (progress.runs, progress.backfill),
            (2, Some((1, 1))),
            "retry must copy the pinned WAL after reader release without any new writes"
        );
        assert_eq!(maintenance.last_copy, due + Duration::from_secs(1));
    }

    fn checkpoint_probe(path: &std::path::Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; \
            CREATE TABLE probe(value INTEGER); INSERT INTO probe VALUES(0); \
            PRAGMA wal_checkpoint(TRUNCATE); PRAGMA synchronous=OFF",
        )
        .unwrap();
        conn
    }

    fn wait_for_completed_backfill(signal: &CheckpointSignal, after_run: u64) {
        let completed = |progress: &CheckpointProgress| {
            progress.runs > after_run
                && progress
                    .backfill
                    .is_some_and(|(log, copied)| log > 0 && log == copied)
        };
        let (progress, _) = signal
            .progress_changed
            .wait_timeout_while(
                signal.progress.lock().unwrap(),
                Duration::from_secs(5),
                |progress| !completed(progress),
            )
            .unwrap();
        assert!(completed(&progress),
            "background connection did not complete backfill: after_run={after_run}, runs={}, backfill={:?}",
            progress.runs, progress.backfill);
    }

    #[test]
    fn frame_count_wakes_maintenance_at_the_size_bound() {
        let (signal, receiver) = CheckpointSignal::new();
        signal.committed(23_999);
        assert_eq!(
            receiver.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );
        signal.committed(24_000);
        assert_eq!(receiver.try_recv(), Ok(()));
    }

    #[test]
    fn size_wakes_background_checkpoint_with_writer_transaction_open_and_reuses_wal() {
        let scratch = crate::ScratchDir::new("background-checkpoint");
        let path = scratch.path().join("pages.db");
        let conn = checkpoint_probe(&path);
        let isolated = IsolatedRegistry::install();
        let registry = isolated.registry;
        let counter = registry.register(Domain::Store, "background");
        let state = super::install(&conn, counter).unwrap();
        let total_bytes = || {
            registry
                .pending()
                .iter()
                .map(|row| row.physical_bytes)
                .sum::<u64>()
        };
        // Keep the worker out until BEGIN IMMEDIATE is open, so the test cannot
        // pass because maintenance happened before the writer took its lock.
        let progress = state.signal.progress.lock().unwrap();
        let before_checkpoint = progress.runs;
        for _ in 0..CHECKPOINT_FRAMES {
            conn.execute("UPDATE probe SET value=value+1", []).unwrap();
        }
        assert_eq!(
            state.signal.frames.load(Ordering::Relaxed),
            CHECKPOINT_FRAMES
        );
        sample(&conn, &state);
        let appended_bytes = total_bytes();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        drop(progress);
        wait_for_completed_backfill(&state.signal, before_checkpoint);
        assert!(
            registry
                .pending()
                .iter()
                .any(|row| row.domain == "store:checkpoint" && row.physical_bytes > 0),
            "checkpoint copies must not disappear into generic store writes"
        );
        assert!(
            !conn.is_autocommit(),
            "the writer transaction must stay open during maintenance"
        );
        assert!(
            total_bytes() > appended_bytes,
            "the background connection must copy database pages"
        );
        let wal_path = path.with_extension("db-wal");
        let before_commit_bytes = std::fs::metadata(&wal_path).unwrap().len();

        conn.execute_batch("ROLLBACK; INSERT INTO probe VALUES(1); BEGIN IMMEDIATE")
            .unwrap();
        let after_commit_bytes = std::fs::metadata(&wal_path).unwrap().len();
        assert_eq!(
            after_commit_bytes, before_commit_bytes,
            "completed backfill must let the next commit reuse the WAL"
        );
        assert_eq!(state.signal.frames.load(Ordering::Relaxed), 1);
        conn.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn write_transactions_credit_the_opening_label_and_nested_scopes() {
        let scratch = crate::ScratchDir::new("write-ledger-labels");
        let conn = Connection::open(scratch.path().join("labels.db")).unwrap();
        conn.pragma_update(None, "page_size", 4_096).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 1).unwrap();
        conn.execute_batch("CREATE TABLE probe (value BLOB)")
            .unwrap();
        // Other tests fold the process-wide registry concurrently, which
        // would acknowledge this test's pending rows between its assertions.
        let isolated = IsolatedRegistry::install();
        let registry = isolated.registry;
        let fallback_scope = "write-ledger-labels-test";
        let fallback = registry.register(Domain::Store, fallback_scope);
        let fallback_pending = || {
            registry
                .pending()
                .into_iter()
                .find(|row| row.domain == "store:unlabelled:connection_setup")
        };
        let state = install(&conn, fallback).unwrap();
        let size: u64 = conn
            .pragma_query_value(None, "page_size", |r| crate::sql_int::get(r, 0))
            .unwrap();
        let fallback_before = fallback_pending();
        ledger::with_store_label("outer", || {
            ledger::with_store_label("inner", || {
                conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO probe VALUES (zeroblob(10000));")
                    .unwrap();
                sample(&conn, &state);
                assert!(
                    state.accounting.lock().unwrap().transaction.is_some(),
                    "sampling must not drain an open transaction"
                );
            });
            // The label at BEGIN owns the transaction, not the label at COMMIT.
            conn.execute_batch("COMMIT").unwrap();
            let written = unsafe { cache_writes(conn.handle(), 0) } as u64;
            sample(&conn, &state);
            let inner = registry
                .pending()
                .into_iter()
                .find(|r| r.domain == "store:inner")
                .expect("inner transaction must credit its label");
            assert_eq!(
                inner.logical_bytes,
                written * size,
                "WAL appends belong to the opening label; maintenance copies are separate"
            );
            assert_eq!(inner.physical_bytes, 32_768);
            assert_eq!(
                fallback_pending(),
                fallback_before,
                "labelled pages cannot credit the fallback"
            );
            conn.execute("INSERT INTO probe VALUES (zeroblob(10000))", [])
                .unwrap();
            sample(&conn, &state);
        });
        conn.execute("INSERT INTO probe VALUES (zeroblob(10000))", [])
            .unwrap();
        sample(&conn, &state);
        assert!(
            registry
                .pending()
                .iter()
                .any(|row| row.domain == "store:inner" && row.physical_bytes > 0),
            "inner transaction must credit its label"
        );
        assert!(
            registry
                .pending()
                .iter()
                .any(|row| row.domain == "store:outer" && row.physical_bytes > 0),
            "outer scope must be restored"
        );
        let fallback_after = fallback_pending().expect("unlabelled writes must credit fallback");
        assert!(
            fallback_after.physical_bytes > fallback_before.map_or(0, |row| row.physical_bytes),
            "unlabelled writes must retain the opening-site fallback"
        );
        let inner_before_read = registry
            .pending()
            .into_iter()
            .find(|row| row.domain == "store:inner");
        let fallback_before_read = fallback_pending();
        conn.execute_batch("SELECT 1").unwrap();
        assert_eq!(
            registry
                .pending()
                .into_iter()
                .find(|row| row.domain == "store:inner"),
            inner_before_read,
            "a later read cannot double count labelled pages"
        );
        assert_eq!(
            fallback_pending(),
            fallback_before_read,
            "a later read cannot double count fallback pages"
        );
        let report_conn = connection();
        let mut state = FoldState::default();
        fold(&report_conn, registry, &mut state, MINUTE_MS, None).unwrap();
        let report = census(&report_conn, registry, &state, 0, None, MINUTE_MS, None).unwrap();
        assert!(report
            .rows
            .iter()
            .any(|r| r.domain == "store:inner" && r.physical_bytes > 0));
    }

    #[test]
    fn stable_labels_reuse_counters_across_folds_and_direct_samples() {
        let scratch = crate::ScratchDir::new("write-ledger-counter-cache");
        let conn = Connection::open(scratch.path().join("cache.db")).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.execute_batch("CREATE TABLE cache_probe (value BLOB)")
            .unwrap();
        let isolated = IsolatedRegistry::install();
        let registry = isolated.registry;
        let state = install(&conn, registry.register(Domain::Store, "")).unwrap();
        let insert = || {
            ledger::with_store_label("cache.probe", || {
                conn.execute("INSERT INTO cache_probe VALUES (zeroblob(10000))", [])
                    .unwrap();
                sample(&conn, &state);
                assert!(
                    state.accounting.lock().unwrap().transaction.is_none(),
                    "direct sampling must not start another SQL statement"
                );
            })
        };
        for _ in 0..20 {
            insert();
        }
        assert_eq!(state.accounting.lock().unwrap().registrations, 1);
        let report_conn = connection();
        let mut fold_state = FoldState::default();
        fold(&report_conn, registry, &mut fold_state, MINUTE_MS, None).unwrap();
        let before = census(
            &report_conn,
            registry,
            &fold_state,
            0,
            None,
            MINUTE_MS,
            None,
        )
        .unwrap();
        for _ in 0..20 {
            insert();
        }
        assert_eq!(
            state.accounting.lock().unwrap().registrations,
            1,
            "a folded counter must stay reusable without registry lookup"
        );
        assert!(registry
            .pending()
            .iter()
            .any(|row| row.domain == "store:cache.probe" && row.physical_bytes > 0));
        fold(&report_conn, registry, &mut fold_state, MINUTE_MS, None).unwrap();
        let after = census(
            &report_conn,
            registry,
            &fold_state,
            0,
            None,
            MINUTE_MS,
            None,
        )
        .unwrap()
        .delta(&before);
        assert!(after
            .rows
            .iter()
            .any(|row| row.domain == "store:cache.probe" && row.physical_bytes > 0));
        ledger::with_store_label("cache.other", || conn.execute_batch("SELECT 1")).unwrap();
        sample(&conn, &state);
        assert_eq!(state.accounting.lock().unwrap().registrations, 2);
        let cache_before = registry
            .pending()
            .into_iter()
            .find(|row| row.domain == "store:cache.probe");
        sample(&conn, &state);
        assert_eq!(
            registry
                .pending()
                .into_iter()
                .find(|row| row.domain == "store:cache.probe"),
            cache_before,
            "direct sampling twice cannot double count"
        );
    }
    #[test]
    fn store_open_preserves_writer_and_maintenance_flush_pragmas() {
        let scratch = crate::ScratchDir::new("checkpoint-flush-pragmas");
        let store = AlfonsoCoreStore::open_cut_release(&crate::dev_descriptor(
            "checkpoint-flush-pragmas",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let apple = i64::from(cfg!(target_vendor = "apple"));
        store
            .with_conn(|conn| {
                let pragma = |name| conn.pragma_query_value::<i64, _>(None, name, |r| r.get(0));
                assert_eq!(
                    (pragma("fullfsync")?, pragma("checkpoint_fullfsync")?),
                    (0, apple),
                    "writer drive flush mode (fullfsync, checkpoint_fullfsync)"
                );
                assert_eq!(pragma("synchronous")?, 2, "writer synchronous");
                Ok(())
            })
            .unwrap();
        let checkpointer = store
            .write_ledger_connection
            .as_ref()
            .and_then(|state| state._checkpointer.as_ref())
            .expect("on-disk store must start a background checkpointer");
        assert_eq!(
            checkpointer.checkpoint_fullfsync, apple,
            "maintenance checkpoint_fullfsync"
        );
    }

    #[test]
    fn store_entrypoints_attribute_unlabelled_writes_and_labelled_reads() {
        let isolated = IsolatedRegistry::install();
        let scratch = crate::ScratchDir::new("ledger-entrypoints");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ledger-entrypoints",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        // Small rows keep the payload in table pages. A large overflow BLOB
        // can bypass the page cache as soon as the WAL has been checkpointed.
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE entry_probe(data BLOB);
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
             INSERT INTO entry_probe SELECT zeroblob(1000) FROM n;",
                )
            })
            .unwrap();
        assert!(isolated.registry.pending().iter().any(|r| r
            .domain
            .starts_with("store:unlabelled:")
            && r.domain
                .contains("store_entrypoints_attribute_unlabelled_writes_and_labelled_reads")
            && r.physical_bytes > 0));
        // Force the checkpointed case instead of racing background maintenance.
        {
            let connection = store.write_ledger_connection.as_ref().unwrap();
            let _checkpointer = connection.signal.progress.lock().unwrap();
            store
                .with_conn(|conn| {
                    let result = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })?;
                    assert_eq!(result, (0, 0, 0));
                    Ok(())
                })
                .unwrap();
        }
        ledger::with_store_label("entry.read", || {
            store.with_read(|conn| {
                conn.execute_batch("PRAGMA mmap_size=0; PRAGMA shrink_memory")?;
                let bytes: i64 =
                    conn.query_row("SELECT SUM(length(data)) FROM entry_probe", [], |row| {
                        row.get(0)
                    })?;
                assert_eq!(bytes, 1_000_000);
                Ok(())
            })
        })
        .unwrap();
        assert!(isolated
            .registry
            .pending()
            .iter()
            .any(|r| r.domain == "store:entry.read" && r.read_bytes >= 1_000_000));
    }

    #[test]
    fn health_top_retains_store_operation_labels() {
        let _isolated = IsolatedRegistry::install();
        let scratch = crate::ScratchDir::new("write-ledger-top-labels");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ledger-top-labels",
            scratch.path().join("top.db").to_string_lossy(),
        ))
        .unwrap();
        ledger::with_store_label("wire.probe", || store.with_conn(|c| {
            c.execute_batch("CREATE TABLE top_probe (value BLOB); INSERT INTO top_probe VALUES (zeroblob(1000000))")
        })).unwrap();
        assert!(store.fold_write_ledger().unwrap());
        assert!(store.writes_top_snapshot().contains("store:wire.probe="));
    }

    #[test]
    fn health_top_keeps_census_window_values_and_tie_order() {
        let conn = connection();
        let registry = Registry::default();
        let state = FoldState {
            baseline: Some(ProcessIo {
                read_bytes: 10,
                written_bytes: 40,
            }),
        };
        let now = 20 * MINUTE_MS + 23;
        let minute = |n| crate::sql_int::bind(n * MINUTE_MS).unwrap();
        conn.execute(
            "INSERT INTO write_ledger_minutes (minute, domain, scope_id, logical, physical, read_bytes) VALUES
             (?1, 'logs', 'a', 1000, 1000, 1000),
             (?2, 'artifacts', 'a', 11, 4, 1),
             (?2, 'artifacts', 'b', 12, 6, 2),
             (?2, 'logs', 'a', 20, 8, 7),
             (?2, 'store', 'a', 200, 20, 300),
             (?3, 'artifacts', 'a', 13, 5, 3),
             (?4, 'logs', 'b', 1000, 1000, 1000)",
            params![minute(9), minute(10), minute(20), minute(21)],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO write_ledger_process_minutes VALUES (?1, 21, 100)",
            [minute(10)],
        )
        .unwrap();
        for (domain, scope, logical, physical, read) in [
            (Domain::Artifacts, "a", 17, 10, 4),
            (Domain::Logs, "a", 30, 12, 11),
            (Domain::Other, "b", 100, 20, 600),
        ] {
            let counter = registry.register(domain, scope);
            counter.credit(logical, physical);
            counter.credit_read(read);
        }

        assert_eq!(
            health_top_domains(&conn, &registry, now).unwrap(),
            "artifacts=25B logs=20B other=20B"
        );
        let report = census(
            &conn,
            &registry,
            &state,
            now - 10 * MINUTE_MS,
            None,
            now,
            Some(ProcessIo {
                read_bytes: 13,
                written_bytes: 70,
            }),
        )
        .unwrap();
        assert_eq!(
            report
                .rows
                .iter()
                .map(|r| {
                    (
                        r.domain.as_str(),
                        r.scope_id.as_str(),
                        r.logical_bytes,
                        r.physical_bytes,
                        r.read_bytes,
                    )
                })
                .collect::<Vec<_>>(),
            [
                ("other", "b", 100, 20, 600),
                ("store", "a", 200, 20, 300),
                ("logs", "a", 50, 20, 18),
                ("artifacts", "a", 41, 19, 8),
                ("artifacts", "b", 12, 6, 2),
            ]
        );
        assert_eq!(report.pending_rows, registry.pending());
        let pending = report.pending_process.unwrap();
        assert_eq!((pending.read_bytes, pending.written_bytes), (3, 30));
        let process = report.process.unwrap();
        assert_eq!((process.read_bytes, process.written_bytes), (24, 130));
        assert_eq!(report.attributed_physical_bytes, 85);
        assert_eq!(report.attributed_read_bytes, 928);
        assert_eq!(report.unattributed_physical_bytes, Some(45));
    }

    #[test]
    fn pinned_reader_and_passive_checkpoint_do_not_block_store_write() {
        use std::sync::mpsc;

        let scratch = crate::ScratchDir::new("checkpoint-pinned-store-reader");
        let path = scratch.join("store.db");
        let store = &crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
            "checkpoint-pinned-store-reader",
            path.to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| conn.execute_batch(
            "CREATE TABLE checkpoint_probe(value INTEGER); INSERT INTO checkpoint_probe VALUES (0);",
        )).unwrap();
        let probe = |conn: &Connection| {
            conn.query_row("SELECT value FROM checkpoint_probe", [], |row| {
                row.get::<_, i64>(0)
            })
        };
        let checkpoint =
            checkpoint_connection(&path, registry().register_store(Some("checkpoint-test")))
                .unwrap();
        let (pinned_tx, pinned_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (written_tx, written_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let reader = scope.spawn(move || {
                store
                    .with_read(|conn| {
                        assert_eq!(probe(conn)?, 0);
                        pinned_tx.send(()).unwrap();
                        let _ = release_rx.recv();
                        assert_eq!(
                            probe(conn)?,
                            0,
                            "the busy reader keeps its original snapshot"
                        );
                        Ok(())
                    })
                    .unwrap()
            });
            let timeout = Duration::from_secs(5);
            let written = pinned_rx.recv_timeout(timeout).and_then(|()| {
                scope.spawn(move || {
                    store
                        .with_conn(|conn| conn.execute("UPDATE checkpoint_probe SET value=1", []))
                        .unwrap();
                    let (log, copied) = passive_checkpoint(&checkpoint).unwrap();
                    assert!(
                        log > copied,
                        "the reader must pin WAL frames: {log} log, {copied} copied"
                    );
                    let result = store
                        .with_conn(|conn| conn.execute("UPDATE checkpoint_probe SET value=2", []));
                    let _ = written_tx.send(result);
                });
                written_rx.recv_timeout(timeout)
            });
            drop(release_tx);
            assert_eq!(
                written
                    .expect("checkpoint and write must finish before releasing the reader")
                    .unwrap(),
                1
            );
            reader.join().unwrap();
        });
        assert_eq!(store.with_read(probe).unwrap(), 2);
    }

    #[test]
    fn health_read_does_not_block_writer_or_cached_health() {
        let _isolated = IsolatedRegistry::install();
        let scratch = crate::ScratchDir::new("write-ledger-top-reader");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ledger-top-reader",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store
            .with_conn(|c| c.execute_batch("CREATE TABLE ledger_writer_probe (value INTEGER)"))
            .unwrap();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let wait = Duration::from_secs(5);
        let store = &store;
        std::thread::scope(|s| {
            let fold = s.spawn(move || {
                let isolated = IsolatedRegistry::install();
                isolated.registry.register(Domain::Logs, "a").credit(1, 1);
                HEALTH_READ_BARRIER.set(Some(Box::new(move || {
                    entered_tx.send(()).unwrap();
                    let _ = resume_rx.recv();
                })));
                store.fold_write_ledger().unwrap()
            });
            entered_rx.recv_timeout(wait).expect("health read reached");
            s.spawn(move || {
                let _isolated = IsolatedRegistry::install();
                let written = store
                    .with_conn(|c| c.execute("INSERT INTO ledger_writer_probe VALUES (1)", []));
                let _ = done_tx.send((written, store.writes_top_snapshot()));
            });
            let finished_while_paused = done_rx.recv_timeout(wait);
            drop(resume_tx);
            let (written, cached) = finished_while_paused
                .expect("writer and cached health must finish before the read resumes");
            assert_eq!(written.unwrap(), 1);
            assert!(cached.is_empty());
            assert!(fold.join().unwrap());
        });
        assert!(store.writes_top_snapshot().contains("logs=1B"));
    }

    #[test]
    fn fold_prepares_one_bucket_upsert_per_transaction() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::atomic::AtomicUsize;

        let mut conn = connection();
        let registry = Registry::default();
        let mut state = FoldState { baseline: None };
        let preparations = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&preparations);
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            if matches!(
                ctx.action,
                AuthAction::Insert {
                    table_name: "write_ledger_minutes"
                }
            ) {
                seen.fetch_add(1, Ordering::Relaxed);
            }
            Authorization::Allow
        }))
        .unwrap();
        for count in [1, 415, 0] {
            for scope in 0..count {
                registry
                    .register(Domain::Logs, scope.to_string())
                    .credit(1, 1);
            }
            fold(&conn, &registry, &mut state, MINUTE_MS, None).unwrap();
            assert_eq!(preparations.swap(0, Ordering::Relaxed), 1, "{count} rows");
        }
    }

    #[test]
    fn busy_fold_defers_and_keeps_all_pending_bytes() {
        let scratch = crate::ScratchDir::new("write-ledger-busy");
        let path = scratch.path().join("busy.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&crate::baseline::objects_sql(&[
            "write_ledger_minutes",
            "write_ledger_process_minutes",
        ]))
        .unwrap();
        conn.execute_batch(&crate::baseline::objects_sql(&[]))
            .unwrap();
        conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        let holder = Connection::open(&path).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        let registry = Registry::default();
        let counter = registry.register(Domain::Logs, "task");
        let mut state = FoldState {
            baseline: Some(ProcessIo::default()),
        };
        counter.credit(11, 7);
        let err = fold(
            &conn,
            &registry,
            &mut state,
            MINUTE_MS,
            Some(ProcessIo {
                written_bytes: 10,
                read_bytes: 0,
            }),
        )
        .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy)
        );
        assert_eq!(registry.pending()[0].physical_bytes, 7);
        assert_eq!(state.baseline.unwrap().written_bytes, 0);
        counter.credit(2, 1);
        holder.execute_batch("ROLLBACK").unwrap();
        fold(
            &conn,
            &registry,
            &mut state,
            2 * MINUTE_MS,
            Some(ProcessIo {
                written_bytes: 20,
                read_bytes: 0,
            }),
        )
        .unwrap();
        let report = census(
            &conn,
            &registry,
            &state,
            0,
            None,
            2 * MINUTE_MS,
            Some(ProcessIo {
                written_bytes: 20,
                read_bytes: 0,
            }),
        )
        .unwrap();
        assert_eq!(
            (report.rows[0].logical_bytes, report.rows[0].physical_bytes),
            (13, 8)
        );
        assert_eq!(report.process.unwrap().written_bytes, 20);
        assert!(registry.pending().is_empty());
    }

    #[test]
    fn fold_defers_while_the_core_writer_is_held() {
        let isolated = IsolatedRegistry::install();
        // A per-test scratch store: the store opens its path as a file, so a
        // literal ":memory:" would be a shared file in the crate directory.
        let dir = crate::ScratchDir::new("ledger-gate");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ledger-gate",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir);
        let counter = isolated
            .registry
            .register(Domain::Other, "ledger-gate-task");
        counter.credit(3, 5);
        let census = store.write_ledger_fold.lock().unwrap();
        assert!(!store.fold_write_ledger().unwrap());
        drop(census);
        store
            .with_conn(|_| {
                assert!(!store.fold_write_ledger().unwrap());
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store
                .writes_census(0, Some("ledger-gate-task"))
                .unwrap()
                .rows[0]
                .physical_bytes,
            5
        );
        assert!(store.fold_write_ledger().unwrap());
        assert_eq!(
            store
                .writes_census(0, Some("ledger-gate-task"))
                .unwrap()
                .rows[0]
                .physical_bytes,
            5
        );
    }
    #[test]
    fn process_minus_attributed_and_live_delta_include_all_scopes() {
        let conn = connection();
        let registry = Registry::default();
        let mut state = FoldState {
            baseline: Some(ProcessIo::default()),
        };
        registry.register(Domain::Logs, "a").credit(25, 40);
        registry.register(Domain::Artifacts, "b").credit(12, 10);
        let after = Some(ProcessIo {
            read_bytes: 3,
            written_bytes: 100,
        });
        fold(&conn, &registry, &mut state, MINUTE_MS, after).unwrap();
        let before = census(&conn, &registry, &state, 0, Some("a"), MINUTE_MS, after).unwrap();
        assert_eq!(before.rows.len(), 1);
        assert_eq!(before.attributed_physical_bytes, 50);
        assert_eq!(before.unattributed_physical_bytes, Some(50));
        registry.register(Domain::Artifacts, "b").credit(1, 5);
        let live = census(
            &conn,
            &registry,
            &state,
            0,
            Some("a"),
            2 * MINUTE_MS,
            Some(ProcessIo {
                read_bytes: 4,
                written_bytes: 120,
            }),
        )
        .unwrap()
        .delta(&before);
        assert_eq!(live.attributed_physical_bytes, 5);
        assert_eq!(live.unattributed_physical_bytes, Some(15));
    }
    #[test]
    fn seven_day_prune_keeps_cutoff_bucket() {
        let conn = connection();
        conn.execute_batch("INSERT INTO write_ledger_minutes (minute,domain,scope_id,logical,physical) VALUES (0,'logs','expired',1,2),(60000,'logs','kept',3,4); INSERT INTO write_ledger_process_minutes VALUES (0,0,2),(60000,0,4)").unwrap();
        let cutoff = prune_cutoff(RETENTION_MS + MINUTE_MS).unwrap();
        assert_eq!(prune(&conn, cutoff, PRUNE_BATCH).unwrap(), 2);
        assert_eq!(
            conn.query_row("SELECT scope_id FROM write_ledger_minutes", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "kept"
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM write_ledger_process_minutes",
                [],
                |r| crate::sql_int::get::<u64>(r, 0)
            )
            .unwrap(),
            1
        );
    }
    #[test]
    fn a_long_backlog_is_pruned_in_batches() {
        let _isolated = IsolatedRegistry::install();
        let scratch = crate::ScratchDir::new("write-ledger-backlog");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ledger-backlog",
            scratch.path().join("backlog.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<?1)
                     INSERT INTO write_ledger_minutes(minute,domain,scope_id,logical,physical)
                     SELECT 0,'logs','expired-'||x,1,1 FROM n",
                    [PRUNE_BATCH as i64 + 1],
                )?;
                conn.execute("INSERT INTO write_ledger_process_minutes VALUES(0,1,1)", [])
            })
            .unwrap();
        let expired = || {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT (SELECT count(*) FROM write_ledger_minutes WHERE minute=0)
                              + (SELECT count(*) FROM write_ledger_process_minutes WHERE minute=0)",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        // The minute's own pass leaves the backlog to the batches.
        assert!(store.fold_write_ledger().unwrap());
        assert_eq!(expired(), PRUNE_BATCH as i64 + 2);
        assert!(store.prune_write_ledger().unwrap(), "more is due");
        assert_eq!(expired(), 2);
        assert!(!store.prune_write_ledger().unwrap());
        assert_eq!(expired(), 0);
    }
    #[test]
    fn unlabelled_opening_site_is_bounded_and_retained_through_nested_scopes() {
        let isolated = IsolatedRegistry::install();
        let scratch = crate::ScratchDir::new("ledger-unlabelled-opening");
        let conn = Connection::open(scratch.join("site.db")).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        let state = install(&conn, isolated.registry.register(Domain::Store, "")).unwrap();
        with_named_site("probe::opening_write", || {
            conn.execute_batch("BEGIN; CREATE TABLE site_probe (value INTEGER)")
                .unwrap();
            ledger::with_store_label("too_late", || conn.execute_batch("COMMIT").unwrap());
            sample(&conn, &state);
        });
        let row = isolated
            .registry
            .pending()
            .into_iter()
            .find(|r| r.domain.starts_with("store:unlabelled:") && r.physical_bytes > 0)
            .unwrap();
        assert_eq!(row.domain, "store:unlabelled:probe::opening_write");
        let mut cache = CounterCache::default();
        cache.counter(&"long_path".repeat(100)).credit(0, 1);
        assert!(isolated
            .registry
            .pending()
            .iter()
            .all(|r| !r.domain.starts_with("store:unlabelled:")
                || r.domain.len() <= "store:unlabelled:".len() + 160));
    }

    #[test]
    fn read_misses_follow_opening_label_on_reads_and_rolled_back_transactions() {
        let isolated = IsolatedRegistry::install();
        let dir = crate::ScratchDir::new("ledger-read-misses");
        let path = dir.join("reads.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE probe(data BLOB); WITH RECURSIVE rows(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM rows WHERE n<200) INSERT INTO probe SELECT zeroblob(1000) FROM rows",
            )
            .unwrap();
        }
        let conn = Connection::open(&path).unwrap();
        let read = ReadLedger::default();
        let query = || {
            conn.query_row("SELECT sum(length(hex(data))) FROM probe", [], |r| {
                crate::sql_int::get::<u64>(r, 0)
            })
            .unwrap()
        };
        ledger::with_store_label("read.open", || {
            let sample = read.start::<fn()>(&conn);
            ledger::with_store_label("read.inner", || assert_eq!(query(), 400000));
            drop(sample);
        });
        let bytes = isolated
            .registry
            .pending()
            .iter()
            .find(|r| r.domain == "store:read.open")
            .unwrap()
            .read_bytes;
        assert!(bytes >= 46 * 4096, "cold table pages must miss even if page-size initialization warms the first pages: {bytes}");
        assert_eq!(bytes % 4096, 0);
        ledger::with_store_label("read.warm", || {
            let _sample = read.start::<fn()>(&conn);
            query();
        });
        assert!(!isolated
            .registry
            .pending()
            .iter()
            .any(|r| r.domain == "store:read.warm"));
        drop(conn);

        let conn = Connection::open(&path).unwrap();
        let state = install(&conn, isolated.registry.register(Domain::Store, "")).unwrap();
        ledger::with_store_label("transaction.open", || conn.execute_batch("BEGIN").unwrap());
        ledger::with_store_label("transaction.inner", || {
            conn.query_row("SELECT sum(length(hex(data))) FROM probe", [], |r| {
                crate::sql_int::get::<u64>(r, 0)
            })
            .unwrap();
            conn.execute_batch("ROLLBACK").unwrap();
        });
        sample(&conn, &state);
        assert!(isolated
            .registry
            .pending()
            .iter()
            .any(|r| r.domain == "store:transaction.open" && r.read_bytes >= 46 * 4096));
        assert!(!isolated
            .registry
            .pending()
            .iter()
            .any(|r| r.domain.ends_with("inner")));
    }

    #[test]
    fn read_attribution_has_constant_status_cost_and_no_warm_sql() {
        let _isolated = IsolatedRegistry::install();
        let conn = Connection::open_in_memory().unwrap();
        let ledger = ReadLedger::default();
        let statements = std::cell::Cell::new(0usize);
        unsafe extern "C" fn trace(
            _: u32,
            ctx: *mut c_void,
            _: *mut c_void,
            _: *mut c_void,
        ) -> c_int {
            let statements = unsafe { &*ctx.cast::<std::cell::Cell<usize>>() };
            statements.set(statements.get() + 1);
            0
        }
        ledger::with_store_label("read.cost", || {
            drop(ledger.start::<fn()>(&conn));
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_STMT as u32,
                    Some(trace),
                    (&statements as *const std::cell::Cell<usize>)
                        .cast_mut()
                        .cast(),
                );
            }
            MISS_STATUS_CALLS.with(|calls| calls.set(0));
            let start = Instant::now();
            for _ in 0..100_000 {
                drop(std::hint::black_box(ledger.start::<fn()>(&conn)));
            }
            eprintln!(
                "read ledger warmed guard: calls=100000 ns_per_call={:.1}",
                start.elapsed().as_nanos() as f64 / 100_000.0
            );
            assert_eq!(MISS_STATUS_CALLS.with(std::cell::Cell::get), 200_000);
            assert_eq!(
                statements.get(),
                0,
                "read accounting must not execute SQL after page-size initialization"
            );
            assert_eq!(ledger.counter.lock().unwrap().registrations, 1);
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
            }
        });
    }

    #[test]
    fn census_discloses_unwindowed_pending_and_live_deltas_preserve_reads_across_folds() {
        let conn = connection();
        let registry = Registry::default();
        let counter = registry.register_store(Some("unlabelled:old_site"));
        counter.credit(0, 71);
        counter.credit_read(100);
        let mut state = FoldState {
            baseline: Some(ProcessIo::default()),
        };
        let before = census(
            &conn,
            &registry,
            &state,
            10 * MINUTE_MS,
            None,
            11 * MINUTE_MS,
            Some(ProcessIo {
                read_bytes: 300,
                written_bytes: 200,
            }),
        )
        .unwrap();
        assert!(before.window_semantics.contains("NOT event-time windowed"));
        assert_eq!(before.pending_rows[0].physical_bytes, 71);
        assert_eq!(before.pending_process.unwrap().written_bytes, 200);
        assert_eq!(before.unlabelled_sites[0].read_bytes, 100);
        counter.credit_read(23);
        fold(
            &conn,
            &registry,
            &mut state,
            12 * MINUTE_MS,
            Some(ProcessIo {
                read_bytes: 310,
                written_bytes: 205,
            }),
        )
        .unwrap();
        let after = census(
            &conn,
            &registry,
            &state,
            10 * MINUTE_MS,
            None,
            12 * MINUTE_MS,
            Some(ProcessIo {
                read_bytes: 310,
                written_bytes: 205,
            }),
        )
        .unwrap();
        assert!(after.pending_rows.is_empty());
        assert_eq!(after.rows[0].read_bytes, 123);
        let delta = after.delta(&before);
        assert_eq!(delta.attributed_read_bytes, 23);
        assert_eq!(delta.rows[0].read_bytes, 23);
        assert_eq!(delta.rows[0].physical_bytes, 0);
        assert_eq!(delta.unlabelled_sites[0].read_bytes, 23);
        assert!(delta.window_semantics.starts_with("live_delta:"));
    }

    #[test]
    fn retained_credit_and_fifty_scope_fold_cost() {
        let registry = Registry::default();
        let counter = registry.register(Domain::Logs, "bench");
        let start = Instant::now();
        for _ in 0..1_000_000 {
            std::hint::black_box(&counter).credit(1, 1);
        }
        eprintln!(
            "write ledger: 1000000 credits elapsed_ns={}",
            start.elapsed().as_nanos()
        );
        for index in 0..50 {
            registry
                .register(Domain::Artifacts, index.to_string())
                .credit(1024, 4096);
        }
        let conn = connection();
        let mut state = FoldState::default();
        let start = Instant::now();
        fold(&conn, &registry, &mut state, MINUTE_MS, None).unwrap();
        eprintln!(
            "write ledger: 51 active scopes fold_us={}",
            start.elapsed().as_micros()
        );
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM write_ledger_minutes", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            51
        );
    }
}
