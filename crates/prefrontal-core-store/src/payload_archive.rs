//! Immutable cold payloads. Live references never precede a verified archive commit.

use base64::{engine::general_purpose::STANDARD, Engine};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::startup_damage::Database;

mod expiry;
pub use expiry::{BriefOf, ClosedItem, TextCursor, TextPage, TitleFromBrief};
pub(crate) mod orphan_sweep;
mod run_trim;

/// Before enabling moves, the archive readers must already be deployed, and the
/// fleet's backup module (Engram) must be confirmed to capture store.db before
/// archive.db in the same pass, so a restore never pairs a store with an older
/// archive.
/// Keeping this a code constant makes rollback to the reader-only release safe.
pub const MOVEMENT_ENABLED: bool = true;
pub const BATCH_ROWS: usize = 4;
pub const BATCH_BYTES: usize = 1024 * 1024;
const QUIET_WINDOW_MS: i64 = 10 * 60 * 1000;
/// A task may finalize, a work item may close, or a snapshot may gain docs.
pub const CANDIDATE_INPUTS: &[&str] = &["manager_task", "work_items", "delivery_snapshot"];

/// The background mover belongs to one open store. Its indexes and the
/// preparation record written after they commit are installed once at runtime.
pub struct PayloadArchiveMover {
    store: Arc<crate::AlfonsoCoreStore>,
    indexes_ready: AtomicBool,
    run_trim_done: AtomicBool,
}

impl PayloadArchiveMover {
    pub fn new(store: Arc<crate::AlfonsoCoreStore>) -> Self {
        Self {
            store,
            indexes_ready: AtomicBool::new(false),
            run_trim_done: AtomicBool::new(false),
        }
    }

    pub fn run(&self) -> Result<BatchReport, crate::CoreStoreError> {
        self.run_scheduled(true)
    }

    /// Advance maintenance, optionally looking for payloads to move first.
    /// Always look for candidates on the first pass with prepared indexes.
    pub fn run_scheduled(
        &self,
        mut read_candidates: bool,
    ) -> Result<BatchReport, crate::CoreStoreError> {
        if !MOVEMENT_ENABLED {
            return Ok(BatchReport::default());
        }
        if !self.indexes_ready.load(Ordering::Relaxed) {
            if !self.store.archive_payload_indexes_ready()? {
                // The startup index builder takes the writer only once the
                // store is serving. Check again on the mover's work cadence.
                return Ok(BatchReport {
                    maintenance_pending: true,
                    ..BatchReport::default()
                });
            }
            self.indexes_ready.store(true, Ordering::Relaxed);
            read_candidates = true;
        }
        let result = self
            .store
            .archive_payload_pass(&self.run_trim_done, read_candidates);
        if result.is_err() {
            // Recheck index readiness after an unexpected mover failure.
            self.indexes_ready.store(false, Ordering::Relaxed);
        }
        result
    }
}

fn ensure_indexes(live: &Connection) -> rusqlite::Result<()> {
    live.execute_batch(include_str!("payload_archive_indexes.sql"))
}

fn indexes_ready(live: &Connection) -> rusqlite::Result<bool> {
    live.query_row("SELECT (SELECT count(*)=7 FROM sqlite_schema WHERE type='index' AND name IN ('manager_task_archive_quiet_pending','delivery_snapshot_archive_pending','manager_task_archive_present','delivery_snapshot_archive_present','manager_task_archive_run_sha256','manager_task_archive_routing_sha256','manager_task_archive_prompt_sha256')) AND EXISTS(SELECT 1 FROM payload_archive_state WHERE singleton=1 AND indexes_prepared_at_ms IS NOT NULL AND index_preparation_duration_ms IS NOT NULL AND index_preparation_writer_hold_ms IS NOT NULL)",[],|r|r.get(0))
}

/// Index construction holds the writer independently of the mover's row and byte
/// budgets. Run it in the background before the first batch, never during boot.
fn prepare_indexes(live: &Connection) -> rusqlite::Result<Duration> {
    tracing::info!("preparing the archive indexes before the first archive batch; the store's writer is held until the build commits");
    let preparation_start = std::time::Instant::now();
    let tx = rusqlite::Transaction::new_unchecked(live, rusqlite::TransactionBehavior::Immediate)?;
    let start = std::time::Instant::now();
    ensure_indexes(&tx)?;
    tx.commit()?;
    let writer_hold = start.elapsed();
    let duration = preparation_start.elapsed();
    // Index existence alone is not a completion receipt. Record measurements
    // only after the index transaction commits; failure here keeps cadence off.
    let recorded = live.execute("UPDATE payload_archive_state SET indexes_prepared_at_ms=?1,index_preparation_duration_ms=?2,index_preparation_writer_hold_ms=?3 WHERE singleton=1",
        params![crate::now_ms() as i64, duration.as_millis() as i64, writer_hold.as_millis() as i64])?;
    if recorded != 1 {
        return Err(failure(
            "archive indexes were built, but recording that they are ready failed, so the archive mover stays off; run the index preparation again",
        ));
    }
    tracing::info!(
        duration_seconds = duration.as_secs_f64(),
        writer_hold_seconds = writer_hold.as_secs_f64(),
        "archive indexes prepared; the store's writer was held for writer_hold_seconds while they were built"
    );
    Ok(writer_hold)
}

pub(crate) fn initialize(
    live: &Connection,
) -> Result<Option<Connection>, (Database, rusqlite::Error)> {
    match initialize_required(live) {
        Ok(archive) => Ok(Some(archive)),
        // A newer archive isn't an unavailable optional file: this process
        // must not start a mover that could later write into it.
        Err((database, error))
            if error
                .sqlite_error()
                .is_some_and(|e| e.extended_code == rusqlite::ffi::SQLITE_FORMAT) =>
        {
            Err((database, error))
        }
        Err((_, error))
            if !references_published(live).map_err(|error| (Database::Store, error))? =>
        {
            tracing::warn!(%error, "archive file can't be opened; nothing has been moved into it yet, so core starts without it and archive moves stay off until it opens");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn references_published(live: &Connection) -> rusqlite::Result<bool> {
    let exists: bool = live.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='payload_archive_state')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(false);
    }
    live.query_row(
        "SELECT references_published FROM payload_archive_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )
}

pub(crate) const ARCHIVE_FORMAT_VERSION: u32 = 1;

fn initialize_required(live: &Connection) -> Result<Connection, (Database, rusqlite::Error)> {
    let store_error = |error| (Database::Store, error);
    let archive_error = |error| (Database::Archive, error);
    if references_published(live).map_err(store_error)?
        && !archive_path(live).map_err(archive_error)?.exists()
    {
        return Err(archive_error(failure("the store has rows moved into the archive file, but that file is missing; restore it from the same backup as the store")));
    }
    let archive = open_archive(live, true).map_err(archive_error)?;
    // Force a WAL frame even on an already initialized, otherwise idle archive.
    // Engram's live page capture requires the WAL file to be present.
    archive
        .pragma_update(None, "user_version", ARCHIVE_FORMAT_VERSION)
        .map_err(archive_error)?;
    for error in check_sample(live, 8).map_err(store_error)? {
        tracing::error!(%error,"archive_integrity_sample_failed");
    }
    Ok(archive)
}

/// Integrity sampling is the only boot read of archived bodies. Ordinary boot
/// restoration and timer scans use the retained live projections instead.
pub fn check_sample(live: &Connection, limit: usize) -> rusqlite::Result<Vec<String>> {
    let published = references_published(live)?;
    if !published {
        return Ok(Vec::new());
    }
    let mut errors = Vec::new();
    let mut stmt=live.prepare("SELECT background_task_id,substrate_run_archive_sha256,routing_archive_sha256,initial_prompt_archive_sha256 FROM manager_task WHERE substrate_run_archive_sha256 IS NOT NULL OR routing_archive_sha256 IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL ORDER BY background_task_id LIMIT ?1")?;
    let mut rows = stmt.query([limit as i64])?;
    while let Some(row) = rows.next()? {
        for field in [
            "substrate_run_archive_sha256",
            "routing_archive_sha256",
            "initial_prompt_archive_sha256",
        ] {
            let hash: Option<String> = row.get(field)?;
            if hash.is_some() {
                let owner = format!("task={} field={field}", row.get::<_, String>(0)?);
                if let Err(error) = resolve_text(live, None, hash, &owner) {
                    errors.push(error.to_string());
                }
            }
        }
    }
    let mut stmt=live.prepare("SELECT work_item_id,execution_generation,internal_docs_archive_json FROM delivery_snapshot WHERE internal_docs_archive_json IS NOT NULL ORDER BY work_item_id,execution_generation LIMIT ?1")?;
    let mut rows = stmt.query([limit as i64])?;
    while let Some(row) = rows.next()? {
        let owner = format!(
            "snapshot={} generation={}",
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?
        );
        if let Err(error) = resolve_docs(live, "[]".into(), row.get(2)?, &owner) {
            errors.push(error.to_string());
        }
    }
    Ok(errors)
}

fn failure(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(message.into().into())
}

pub fn archive_path(live: &Connection) -> rusqlite::Result<PathBuf> {
    let path = live
        .path()
        .filter(|p| !p.is_empty())
        .ok_or_else(|| failure("archive_path_missing"))?;
    Ok(PathBuf::from(path).with_file_name("archive.db"))
}

fn open_archive(live: &Connection, writable: bool) -> rusqlite::Result<Connection> {
    #[cfg(test)]
    if !writable {
        ARCHIVE_OPENS.with(|n| n.set(n.get() + 1));
        ARCHIVE_READ_HOOK.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook();
            }
        });
    }
    let flags = if writable {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
    } else {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let path = archive_path(live)?;
    let archive = Connection::open_with_flags(&path, flags).map_err(|error| {
        if cortexkit_store::sqlite_error_is_damaged(&error) {
            error
        } else {
            failure(format!("archive_open_failed: {error}"))
        }
    })?;
    let format: i64 = archive.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if writable && format > i64::from(ARCHIVE_FORMAT_VERSION) {
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FORMAT),
            Some(format!(
                "store_ahead: the archive has format {format} but this binary knows only up to {ARCHIVE_FORMAT_VERSION}; \
                 a newer version has written it, so install that version or a later one"
            )),
        ));
    }
    crate::statement_cache::configure_statement_cache(&archive)?;
    // SQLite derives new sidecar permissions from the database file. Tighten
    // the database before enabling WAL, using the same helper as store.db.
    cortexkit_lease::protect_file(&path)
        .map_err(|e| failure(format!("archive_file_protection_failed: {e}")))?;
    set_wal_persistence(&archive, true)?;
    archive.busy_timeout(Duration::from_secs(5))?;
    // The store's flush setting only reaches its writer, not these raw archive
    // connections. Keep full drive-cache flushes for the archive's rare writes.
    archive.pragma_update(None, "fullfsync", true)?;
    archive.pragma_update(None, "checkpoint_fullfsync", true)?;
    if writable {
        archive.pragma_update(None, "journal_mode", "WAL")?;
        crate::overwrite_deleted::enable(&archive)?;
        if !crate::test_stores_skip_flushes() {
            archive.pragma_update(None, "synchronous", "FULL")?;
        }
        archive.execute_batch("CREATE TABLE IF NOT EXISTS blob(sha256 TEXT PRIMARY KEY, bytes BLOB NOT NULL) WITHOUT ROWID;")?;
    }
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        cortexkit_lease::protect_file(std::path::Path::new(&sidecar))
            .map_err(|e| failure(format!("archive_file_protection_failed: {e}")))?;
    }
    Ok(archive)
}

pub(crate) fn set_wal_persistence(archive: &Connection, persist: bool) -> rusqlite::Result<()> {
    let mut persist = std::os::raw::c_int::from(persist);
    // SAFETY: SQLite owns the live handle; this call is synchronous and the
    // c_int outlives it. SQLITE_FCNTL_PERSIST_WAL expects exactly that pointer.
    let code = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            archive.handle(),
            b"main\0".as_ptr().cast(),
            rusqlite::ffi::SQLITE_FCNTL_PERSIST_WAL,
            (&mut persist as *mut std::os::raw::c_int).cast(),
        )
    };
    if code != rusqlite::ffi::SQLITE_OK {
        return Err(failure(format!(
            "archive_wal_persistence_failed: code={code}"
        )));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn open_archive_for_test(live: &Connection) -> rusqlite::Result<Connection> {
    open_archive(live, true)
}

pub(crate) fn open_read_keeper(live: &Connection) -> rusqlite::Result<Option<Connection>> {
    let archive = open_archive(live, false)?;
    archive
        .query_row("SELECT 1 FROM blob LIMIT 1", [], |r| r.get::<_, i64>(0))
        .optional()?;
    Ok(Some(archive))
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn read_blob(archive: &Connection, hash: &str, owner: &str) -> rusqlite::Result<Vec<u8>> {
    #[cfg(any(test, feature = "test-support"))]
    BLOB_READS.with(|count| count.set(count.get() + 1));
    let bytes: Vec<u8> = archive
        .query_row("SELECT bytes FROM blob WHERE sha256=?1", [hash], |r| {
            r.get(0)
        })
        .optional()
        .map_err(|error| {
            failure(format!(
                "archive_blob_read_failed: {owner} sha256={hash}: {error}"
            ))
        })?
        .ok_or_else(|| failure(format!("archive_blob_missing: {owner} sha256={hash}")))?;
    if digest(&bytes) != hash {
        return Err(failure(format!(
            "archive_blob_hash_mismatch: {owner} sha256={hash}"
        )));
    }
    Ok(bytes)
}

#[cfg(any(test, feature = "test-support"))]
thread_local! { static BLOB_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Archived payload blobs read on the calling thread, for tests in dependent crates that
/// bound how often a hot path restores archived task bodies.
#[cfg(feature = "test-support")]
pub fn blob_reads_on_this_thread() -> usize {
    BLOB_READS.with(std::cell::Cell::get)
}
#[cfg(test)]
thread_local! { static ARCHIVE_OPENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! {
    static ARCHIVE_READ_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn resolve_text(
    live: &Connection,
    inline: Option<String>,
    hash: Option<String>,
    owner: &str,
) -> rusqlite::Result<Option<String>> {
    TextResolver::new(live).resolve(inline, hash, owner)
}

struct TextResolver<'a> {
    live: &'a Connection,
    archive: Option<Connection>,
}

impl<'a> TextResolver<'a> {
    fn new(live: &'a Connection) -> Self {
        Self {
            live,
            archive: None,
        }
    }

    fn resolve(
        &mut self,
        inline: Option<String>,
        hash: Option<String>,
        owner: &str,
    ) -> rusqlite::Result<Option<String>> {
        if hash.is_none() {
            return Ok(inline);
        }
        if self.archive.is_none() {
            self.archive = Some(open_archive(self.live, false).map_err(|error| {
                failure(format!(
                    "{error}: {owner} sha256={}",
                    hash.as_deref().unwrap()
                ))
            })?);
        }
        String::from_utf8(read_blob(
            self.archive.as_ref().unwrap(),
            hash.as_deref().unwrap(),
            owner,
        )?)
        .map(Some)
        .map_err(|e| failure(format!("archive_text_invalid: {owner}: {e}")))
    }
}

pub(crate) fn task_column(
    live: &Connection,
    row: &Row<'_>,
    name: &str,
    reference: &str,
) -> rusqlite::Result<Option<String>> {
    let owner: String = row.get("background_task_id")?;
    resolve_text(
        live,
        row.get(name)?,
        optional_column(row, reference)?,
        &format!("task={owner} field={name}"),
    )
}

// Read-only opens after the boot-failure breaker trips do not migrate. A pre-archive schema has
// inline bytes only; a missing new column is not a missing archived object.
pub(crate) fn optional_column<T: rusqlite::types::FromSql>(
    row: &Row<'_>,
    name: &str,
) -> rusqlite::Result<Option<T>> {
    match row.get(name) {
        Err(rusqlite::Error::InvalidColumnName(_)) => Ok(None),
        value => value,
    }
}

/// Writers no longer materialize an archived run before replacing it: the archive
/// triggers clear the reference when the run column changes. Tests keep this to
/// replay the old materialize-then-remove interleaving against those triggers.
#[cfg(test)]
pub(crate) fn materialize_run_tx(live: &Connection, task: &str) -> rusqlite::Result<()> {
    let previous=live.query_row("SELECT background_task_id,substrate_run_json,substrate_run_archive_sha256 FROM manager_task WHERE background_task_id=?1",[task],|row| {
        if row.get::<_,Option<String>>("substrate_run_archive_sha256")?.is_none() { return Ok(None); }
        task_column(live,row,"substrate_run_json","substrate_run_archive_sha256").map(Some)
    }).optional()?.flatten();
    if let Some(raw) = previous {
        live.execute("UPDATE manager_task SET substrate_run_json=?2,substrate_run_archive_sha256=NULL,substrate_run_scan_json=NULL,first_send_confirmed=NULL WHERE background_task_id=?1",params![task,raw])?;
        crate::task_run_observation::remember_structure(
            live,
            task,
            &crate::task_run_observation::structural_digest(raw.as_deref()),
        )?;
    }
    Ok(())
}

pub(crate) struct TaskPayload {
    task: prefrontal_core::manager::ManagerTaskRecord,
    references: [Option<String>; 3],
}

impl TaskPayload {
    pub(crate) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        // Missing columns mean a pre-archive read-only schema, not a missing blob.
        // A deleted text has no reference. The projection's summary stands in for
        // a deleted run or routing, and the record says when each was deleted.
        Ok(Self {
            task: crate::manager::row_to_task_projection(row)?,
            references: [
                optional_column(row, "substrate_run_archive_sha256")?,
                optional_column(row, "routing_archive_sha256")?,
                optional_column(row, "initial_prompt_archive_sha256")?,
            ],
        })
    }

    fn archived(&self) -> bool {
        self.references.iter().any(Option::is_some)
    }

    fn restore(
        mut self,
        resolver: &mut TextResolver<'_>,
    ) -> rusqlite::Result<prefrontal_core::manager::ManagerTaskRecord> {
        for ((field, name), reference) in [
            (&mut self.task.substrate_run_json, "substrate_run_json"),
            (&mut self.task.routing_json, "routing_json"),
            (&mut self.task.initial_prompt_json, "initial_prompt_json"),
        ]
        .into_iter()
        .zip(self.references)
        {
            if reference.is_some() {
                *field = resolver.resolve(
                    None,
                    reference,
                    &format!("task={} field={name}", self.task.background_task_id),
                )?;
            }
        }
        Ok(self.task)
    }
}

pub(crate) fn full_task(
    live: &Connection,
    row: &Row<'_>,
) -> rusqlite::Result<prefrontal_core::manager::ManagerTaskRecord> {
    TaskPayload::from_row(row)?.restore(&mut TextResolver::new(live))
}

pub(crate) fn hydrate(
    live: &Connection,
    task: prefrontal_core::manager::ManagerTaskRecord,
) -> rusqlite::Result<prefrontal_core::manager::ManagerTaskRecord> {
    // Keyed getters already used the conn-aware full decoder. Heartbeat
    // hydration must happen after that decoder, never on the heartbeat-only
    // JSON marked by _core_archive_projection, which omits the full run body.
    crate::task_run_heartbeat::hydrate(live, task)
}

pub(crate) fn hydrate_many(
    live: &Connection,
    tasks: Vec<TaskPayload>,
) -> rusqlite::Result<Vec<prefrontal_core::manager::ManagerTaskRecord>> {
    let mut resolver = TextResolver::new(live);
    let tasks = tasks
        .into_iter()
        .map(|task| task.restore(&mut resolver))
        .collect::<rusqlite::Result<_>>()?;
    crate::task_run_heartbeat::hydrate_many(live, tasks)
}

pub(crate) fn hydrate_legacy_list(
    live: &Connection,
    tasks: Vec<TaskPayload>,
) -> rusqlite::Result<Vec<prefrontal_core::manager::ManagerTaskRecord>> {
    if tasks.iter().filter(|task| task.archived()).count() > 100 {
        return Err(failure("archive_list_page_required: this list holds more than 100 tasks whose payloads are archived. Read it page by page."));
    }
    hydrate_many(live, tasks)
}

fn projections(
    live: &Connection,
    sql: &str,
    values: &[&dyn rusqlite::ToSql],
) -> rusqlite::Result<Vec<prefrontal_core::manager::ManagerTaskRecord>> {
    let rows = live
        .prepare(sql)?
        .query_map(values, crate::manager::row_to_task_projection)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    crate::task_run_heartbeat::hydrate_many(live, rows)
}

fn parse(raw: &str) -> rusqlite::Result<Value> {
    serde_json::from_str(raw).map_err(|e| failure(format!("archive_json_invalid: {e}")))
}

fn doc_manifest(raw: &str, blobs: &mut Vec<(String, Vec<u8>)>) -> rusqlite::Result<String> {
    let mut docs = parse(raw)?;
    let entries = docs
        .as_array_mut()
        .ok_or_else(|| failure("archive_docs_not_array"))?;
    for entry in entries {
        let Some(body) = entry.get("content_base64").and_then(Value::as_str) else {
            continue;
        };
        let bytes = STANDARD
            .decode(body)
            .map_err(|e| failure(format!("archive_base64_invalid: {e}")))?;
        // Re-encoding must not change a legacy body's spelling.
        if STANDARD.encode(&bytes) != body {
            return Err(failure("archive_base64_noncanonical"));
        }
        let hash = digest(&bytes);
        let object = entry
            .as_object_mut()
            .ok_or_else(|| failure("archive_doc_not_object"))?;
        if object.contains_key("archive_sha256") {
            return Err(failure("archive_doc_reserved_key"));
        }
        object.remove("content_base64");
        object.insert("archive_sha256".into(), Value::String(hash.clone()));
        blobs.push((hash, bytes));
    }
    Ok(docs.to_string())
}

pub(crate) fn resolve_docs(
    live: &Connection,
    inline: String,
    manifest: Option<String>,
    owner: &str,
) -> rusqlite::Result<String> {
    let Some(manifest) = manifest else {
        return Ok(inline);
    };
    let mut docs = parse(&manifest)?;
    let mut archive = None;
    for entry in docs
        .as_array_mut()
        .ok_or_else(|| failure("archive_docs_not_array"))?
    {
        if let Some(reference) = entry.get("archive_sha256") {
            let hash = reference
                .as_str()
                .ok_or_else(|| failure(format!("archive_reference_invalid: {owner}")))?;
            if archive.is_none() {
                archive = Some(
                    open_archive(live, false)
                        .map_err(|error| failure(format!("{error}: {owner} sha256={hash}")))?,
                );
            }
            let bytes = read_blob(archive.as_ref().unwrap(), hash, owner)?;
            let entry = entry.as_object_mut().unwrap();
            entry.remove("archive_sha256");
            entry.insert(
                "content_base64".into(),
                Value::String(STANDARD.encode(bytes)),
            );
        }
    }
    Ok(docs.to_string())
}

fn projection(raw: Option<&str>, keys: &[&str]) -> Option<String> {
    let value: Value = serde_json::from_str(raw?).ok()?;
    let mut result = Map::new();
    for key in keys {
        if let Some(value) = value.get(*key) {
            result.insert((*key).into(), value.clone());
        }
    }
    Some(Value::Object(result).to_string())
}

fn routing_projection(raw: Option<&str>) -> Option<String> {
    projection(
        raw,
        &[
            "project_id",
            "decisionID",
            "selectionDecisionID",
            "modelPin",
            "requirements",
        ],
    )
}

fn run_projection(raw: Option<&str>) -> Option<String> {
    let keys = [
        "active_run_id",
        "latest_run_id",
        "run_id",
        "mason_initial_run_id",
        "mason_initial_started_at",
        "mason_run_anchors",
        "mason_anchor_repaired_through",
        "mason_submissions",
        "mason_submit_tool",
        "abort_initiated",
        "session_executions",
        "queued_send_ids",
        "queued_submission_ids",
        "unknown_send_ids",
        "pending_steers",
        "completed_steers",
        "last_active_status_at",
        "last_control_event_at",
        "plan",
        "refreshed_plan",
    ];
    let mut result: Value = serde_json::from_str(raw?).ok()?;
    let object = result.as_object_mut()?;
    object.retain(|key, value| {
        keys.contains(&key.as_str())
            || key == "last_send"
            || key == "run_sends" && value.is_object()
    });
    run_trim::trim_sends(object);
    object.insert("_core_archive_projection".into(), Value::from(1));
    Some(result.to_string())
}

fn heartbeat_projection(raw: Option<&str>) -> Option<String> {
    let mut value: Value = serde_json::from_str(&projection(
        raw,
        &[
            "active_run_id",
            "latest_run_id",
            "last_active_status_at",
            "last_control_event_at",
        ],
    )?)
    .ok()?;
    value["_core_archive_projection"] = Value::from(1);
    Some(value.to_string())
}

enum Candidate {
    Task {
        id: String,
        run: Option<String>,
        routing: Option<String>,
        prompt: Option<String>,
    },
    Docs {
        id: String,
        generation: i64,
        raw: String,
    },
}

impl Candidate {
    fn key(&self) -> (&str, &str, i64) {
        match self {
            Self::Task { id, .. } => ("task", id, 0),
            Self::Docs { id, generation, .. } => ("docs", id, *generation),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Task {
                run,
                routing,
                prompt,
                ..
            } => [run, routing, prompt]
                .into_iter()
                .map(|s| s.as_ref().map_or(0, String::len))
                .sum(),
            Self::Docs { raw, .. } => raw.len(),
        }
    }
}

#[derive(Debug, Default)]
pub struct BatchReport {
    pub selected: usize,
    pub selected_bytes: usize,
    pub moved: usize,
    pub verified_blobs: usize,
    pub quarantined: usize,
    pub maintenance_pending: bool,
}

struct PreparedBatch {
    report: BatchReport,
    candidates: Vec<(
        Candidate,
        Result<Option<DocPublication>, String>,
        TaskPublication,
    )>,
    quiet_cutoff: i64,
}

struct DocPublication {
    manifest: String,
    hashes: Vec<String>,
}

#[derive(Default)]
struct TaskPublication {
    hashes: [Option<String>; 3],
    run: Option<String>,
    routing: Option<String>,
    heartbeat: Option<String>,
    structure: Option<String>,
}

impl TaskPublication {
    fn prepare(candidate: &Candidate) -> Self {
        match candidate {
            Candidate::Task {
                run,
                routing,
                prompt,
                ..
            } => Self {
                hashes: [run, routing, prompt]
                    .map(|raw| raw.as_ref().map(|raw| digest(raw.as_bytes()))),
                run: run_projection(run.as_deref()),
                routing: routing_projection(routing.as_deref()),
                heartbeat: heartbeat_projection(run.as_deref()),
                structure: run
                    .as_deref()
                    .map(|raw| crate::task_run_observation::structural_digest(Some(raw))),
            },
            Candidate::Docs { .. } => Self::default(),
        }
    }
}

// Start with the small pending index, not all terminal work items. CROSS JOIN
// fixes the loop order so an empty mover pass cannot scan finished history.
const DOC_CANDIDATES_SQL: &str = "SELECT d.work_item_id,d.execution_generation,d.internal_docs_json FROM delivery_snapshot d INDEXED BY delivery_snapshot_archive_pending CROSS JOIN work_items w ON w.id=d.work_item_id WHERE d.internal_docs_archive_json IS NULL AND d.internal_docs_json != '[]' AND w.status IN ('done','cancelled') AND NOT EXISTS(SELECT 1 FROM payload_archive_quarantine q WHERE q.kind='docs' AND q.owner=d.work_item_id AND q.generation=d.execution_generation) ORDER BY d.work_item_id,d.execution_generation LIMIT +?1";
const TASK_CANDIDATES_SQL: &str = "SELECT background_task_id,CASE WHEN substrate_run_archive_sha256 IS NULL THEN substrate_run_json END,routing_json,initial_prompt_json FROM manager_task INDEXED BY manager_task_archive_quiet_pending WHERE finalized_at IS NOT NULL AND ((substrate_run_json IS NOT NULL AND substrate_run_archive_sha256 IS NULL) OR routing_json IS NOT NULL OR initial_prompt_json IS NOT NULL) AND time_updated<=?1 AND NOT EXISTS(SELECT 1 FROM payload_archive_quarantine q WHERE q.kind='task' AND q.owner=background_task_id AND q.generation=0) ORDER BY time_updated,background_task_id LIMIT +?2";

// One oversized row may exceed the byte budget, but no second row is loaded
// after that row. The row cap also bounds manifests containing no bodies.
#[cfg(any(test, feature = "test-support"))]
fn prepare_batch(
    live: &Connection,
    row_limit: usize,
    byte_limit: usize,
) -> rusqlite::Result<PreparedBatch> {
    prepare_batch_at(live, row_limit, byte_limit, crate::now_ms())
}

fn prepare_batch_at(
    live: &Connection,
    row_limit: usize,
    byte_limit: usize,
    now_ms: i64,
) -> rusqlite::Result<PreparedBatch> {
    let quiet_cutoff = now_ms.saturating_sub(QUIET_WINDOW_MS);
    let mut candidates = Vec::new();
    let mut bytes = 0;
    {
        let mut stmt = live.prepare_cached(TASK_CANDIDATES_SQL)?;
        let mut rows = stmt.query(params![quiet_cutoff, row_limit as i64])?;
        while bytes < byte_limit {
            let Some(r) = rows.next()? else {
                break;
            };
            let candidate = Candidate::Task {
                id: r.get(0)?,
                run: r.get(1)?,
                routing: r.get(2)?,
                prompt: r.get(3)?,
            };
            bytes += candidate.bytes();
            candidates.push(candidate);
        }
    }
    if candidates.len() < row_limit && bytes < byte_limit {
        let mut stmt = live.prepare_cached(DOC_CANDIDATES_SQL)?;
        let mut rows = stmt.query([(row_limit - candidates.len()) as i64])?;
        while bytes < byte_limit {
            let Some(r) = rows.next()? else {
                break;
            };
            let candidate = Candidate::Docs {
                id: r.get(0)?,
                generation: r.get(1)?,
                raw: r.get(2)?,
            };
            bytes += candidate.bytes();
            candidates.push(candidate);
        }
    }
    let mut report = BatchReport {
        selected: candidates.len(),
        selected_bytes: bytes,
        ..Default::default()
    };
    if candidates.is_empty() {
        return Ok(PreparedBatch {
            report,
            candidates: Vec::new(),
            quiet_cutoff,
        });
    }
    let archive = open_archive(live, true)?;
    let mut prepared = Vec::new();
    for candidate in candidates {
        // Hashes and JSON projections are independent of the live transaction.
        // Even an oversized single row must not do that CPU work on the writer.
        let publication = TaskPublication::prepare(&candidate);
        let mut blobs = Vec::new();
        let manifest = match &candidate {
            Candidate::Task {
                run,
                routing,
                prompt,
                ..
            } => {
                for raw in [run, routing, prompt].into_iter().flatten() {
                    blobs.push((digest(raw.as_bytes()), raw.as_bytes().to_vec()));
                }
                None
            }
            Candidate::Docs { raw, .. } => match doc_manifest(raw, &mut blobs) {
                Ok(manifest) => Some(manifest),
                Err(error) => {
                    prepared.push((candidate, Err(error.to_string()), publication));
                    continue;
                }
            },
        };
        {
            let tx = archive.unchecked_transaction()?;
            for (hash, bytes) in &blobs {
                tx.execute(
                    "INSERT OR IGNORE INTO blob(sha256,bytes) VALUES (?1,?2)",
                    params![hash, bytes],
                )?;
            }
            tx.commit()?;
        }
        let owner = match &candidate {
            Candidate::Task { id, .. } => format!("task={id} move_verify"),
            Candidate::Docs { id, generation, .. } => {
                format!("snapshot={id} generation={generation} move_verify")
            }
        };
        for (hash, _) in &blobs {
            read_blob(&archive, hash, &owner)?;
            report.verified_blobs += 1;
        }
        let docs = manifest.map(|manifest| DocPublication {
            manifest,
            hashes: blobs.into_iter().map(|(hash, _)| hash).collect(),
        });
        prepared.push((candidate, Ok(docs), publication));
    }
    Ok(PreparedBatch {
        report,
        candidates: prepared,
        quiet_cutoff,
    })
}

fn publish_batch(live: &Connection, batch: PreparedBatch) -> rusqlite::Result<BatchReport> {
    let PreparedBatch {
        mut report,
        candidates,
        quiet_cutoff,
    } = batch;
    if candidates.is_empty() {
        return Ok(report);
    }
    let mut tx = live.unchecked_transaction()?;
    let mut quarantined = Vec::new();
    for (candidate, docs, publication) in candidates {
        let result = (|| {
            let docs = docs.as_ref().map_err(|error| failure(error.clone()))?;
            let savepoint = tx.savepoint()?;
            let moved = match &candidate {
            Candidate::Task {id,run,routing,prompt} if run.is_some() => savepoint.execute("UPDATE manager_task SET substrate_run_json=?10,routing_json=NULL,initial_prompt_json=NULL,
                first_send_confirmed=NULL,
                substrate_run_archive_sha256=COALESCE(?5,substrate_run_archive_sha256),routing_archive_sha256=COALESCE(?6,routing_archive_sha256),initial_prompt_archive_sha256=COALESCE(?7,initial_prompt_archive_sha256),
                substrate_run_scan_json=COALESCE(?8,substrate_run_scan_json),routing_scan_json=COALESCE(?9,routing_scan_json)
                WHERE background_task_id=?1 AND finalized_at IS NOT NULL AND time_updated<=?11 AND (substrate_run_json IS ?2 OR (?2 IS NULL AND substrate_run_archive_sha256 IS NOT NULL)) AND routing_json IS ?3 AND initial_prompt_json IS ?4",
                params![id,run,routing,prompt,publication.hashes[0],publication.hashes[1],publication.hashes[2],
                    publication.run, publication.routing, publication.heartbeat, quiet_cutoff])?,
            // The run body is already archived. Updating its live projection
            // would trip the projection-write guard; publish only routing/prompt.
            Candidate::Task {id,routing,prompt,..} => savepoint.execute("UPDATE manager_task SET routing_json=NULL,initial_prompt_json=NULL,
                routing_archive_sha256=COALESCE(?4,routing_archive_sha256),initial_prompt_archive_sha256=COALESCE(?5,initial_prompt_archive_sha256),routing_scan_json=COALESCE(?6,routing_scan_json)
                WHERE background_task_id=?1 AND finalized_at IS NOT NULL AND time_updated<=?7 AND (substrate_run_json IS NULL OR substrate_run_archive_sha256 IS NOT NULL) AND routing_json IS ?2 AND initial_prompt_json IS ?3",
                params![id,routing,prompt,publication.hashes[1],publication.hashes[2],publication.routing,quiet_cutoff])?,
            Candidate::Docs {id,generation,raw} => savepoint.execute("UPDATE delivery_snapshot SET internal_docs_json='[]',internal_docs_archive_json=?4 WHERE work_item_id=?1 AND execution_generation=?2 AND internal_docs_json=?3 AND internal_docs_archive_json IS NULL AND EXISTS(SELECT 1 FROM work_items WHERE id=?1 AND status IN ('done','cancelled'))",params![id,generation,raw,docs.as_ref().map(|docs| &docs.manifest)])?,
        };
            if moved > 0 {
                for hash in publication.hashes.iter().flatten() {
                    orphan_sweep::clear_mark(&savepoint, hash)?;
                }
                if let (Candidate::Docs { id, generation, .. }, Some(docs)) = (&candidate, docs) {
                    orphan_sweep::record_doc_refs(&savepoint, id, *generation, &docs.hashes)?;
                    for hash in &docs.hashes {
                        orphan_sweep::clear_mark(&savepoint, hash)?;
                    }
                }
                if let Candidate::Task {
                    id, run: Some(_), ..
                } = &candidate
                {
                    // The live row now contains only a projection; its comparison
                    // digest must continue to describe the full archived document.
                    crate::task_run_observation::remember_structure(
                        &savepoint,
                        id,
                        publication
                            .structure
                            .as_deref()
                            .expect("prepared run digest"),
                    )?;
                }
            }
            savepoint.commit()?;
            Ok::<_, rusqlite::Error>(moved)
        })();
        match result {
            Ok(moved) => report.moved += moved,
            Err(error) => {
                let (kind, owner, generation) = candidate.key();
                let inserted = tx.execute("INSERT OR IGNORE INTO payload_archive_quarantine(kind,owner,generation,reason) VALUES (?1,?2,?3,?4)", params![kind,owner,generation,error.to_string()])?;
                if inserted > 0 {
                    quarantined.push((
                        kind.to_owned(),
                        owner.to_owned(),
                        generation,
                        error.to_string(),
                    ));
                    report.quarantined += 1;
                }
            }
        }
    }
    tx.commit()?;
    for (kind, owner, generation, reason) in quarantined {
        tracing::warn!(%kind,%owner,generation,%reason,"archive left this row in the live store because it could not be moved; the mover skips it until the row is fixed and its quarantine entry is removed");
    }
    Ok(report)
}

impl crate::AlfonsoCoreStore {
    pub fn archive_payload_indexes_ready(&self) -> Result<bool, crate::CoreStoreError> {
        self.with_read(indexes_ready)
    }

    /// Prepare once in the mover's background task, before its first batch.
    /// Interrupted builds are safe to retry: readiness requires every index
    /// and the receipt written after the index transaction commits.
    pub fn prepare_archive_payload_indexes(&self) -> Result<Duration, crate::CoreStoreError> {
        // As with delivery retention, release the writer between large index
        // builds and skip each index that already committed on a prior attempt.
        let mut longest = Duration::ZERO;
        for (name, sql) in orphan_sweep::REFERENCE_INDEXES {
            let hold = self.with_conn(|live| {
                if live.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1)",
                    [name],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Ok(Duration::ZERO);
                }
                let tx = rusqlite::Transaction::new_unchecked(
                    live,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let start = std::time::Instant::now();
                tx.execute_batch(sql)?;
                tx.commit()?;
                let elapsed = start.elapsed();
                tracing::info!(
                    index = name,
                    duration_seconds = elapsed.as_secs_f64(),
                    "archive reference index prepared; the store writer was held during the build"
                );
                Ok(elapsed)
            })?;
            longest = longest.max(hold);
        }
        Ok(longest.max(self.with_conn(prepare_indexes)?))
    }

    /// Put a snapshot in archived format without changing a lifecycle fixture's
    /// eligibility. Only reader integration tests use this temporary status.
    #[cfg(feature = "test-support")]
    pub fn archive_snapshot_reader_fixture(
        &self,
        item: &str,
    ) -> Result<BatchReport, crate::CoreStoreError> {
        let _sweep = self.archive_sweep.lock().unwrap_or_else(|e| e.into_inner());
        self.with_conn(|live| {
            let status: String =
                live.query_row("SELECT status FROM work_items WHERE id=?1", [item], |r| {
                    r.get(0)
                })?;
            live.execute("UPDATE work_items SET status='done' WHERE id=?1", [item])?;
            let moved = move_batch(live, BATCH_ROWS, BATCH_BYTES);
            live.execute(
                "UPDATE work_items SET status=?2 WHERE id=?1",
                params![item, status],
            )?;
            moved
        })
    }

    /// Maintenance callers deliberately do not hydrate cold payload references.
    pub fn live_task_projections_by_parent(
        &self,
        parent: &str,
    ) -> Result<Vec<prefrontal_core::manager::ManagerTaskRecord>, crate::CoreStoreError> {
        self.with_read(|live| {
            projections(
                live,
                "SELECT * FROM manager_task WHERE parent_session_id=?1 ORDER BY time_created",
                &[&parent],
            )
        })
    }

    pub fn live_task_projections_by_ids(
        &self,
        ids: &[String],
    ) -> Result<Vec<prefrontal_core::manager::ManagerTaskRecord>, crate::CoreStoreError> {
        let ids =
            serde_json::to_string(ids).map_err(|e| crate::CoreStoreError::new(e.to_string()))?;
        self.with_read(|live|projections(live,"SELECT * FROM manager_task WHERE background_task_id IN (SELECT value FROM json_each(?1))", &[&ids]))
    }

    pub fn live_task_projections_by_sessions(
        &self,
        sessions: &[String],
    ) -> Result<Vec<prefrontal_core::manager::ManagerTaskRecord>, crate::CoreStoreError> {
        let sessions = serde_json::to_string(sessions)
            .map_err(|e| crate::CoreStoreError::new(e.to_string()))?;
        self.with_read(|live| {
            projections(
                live,
                "SELECT * FROM manager_task WHERE session_id IN (SELECT value FROM json_each(?1))",
                &[&sessions],
            )
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn live_task_projections_updated_since(
        &self,
        since: i64,
    ) -> Result<Vec<prefrontal_core::manager::ManagerTaskRecord>, crate::CoreStoreError> {
        self.with_read(|live| {
            let retry_updates = crate::mason_report_retry::updated_since_union(live)?;
            projections(live,&format!("SELECT * FROM manager_task WHERE background_task_id IN (SELECT background_task_id FROM manager_task WHERE time_updated>=?1 UNION SELECT background_task_id FROM manager_task_run_heartbeat WHERE time_updated>=?1{retry_updates}) ORDER BY time_created"), &[&since])
        })
    }

    pub fn archive_payload_batch(&self) -> Result<BatchReport, crate::CoreStoreError> {
        if !MOVEMENT_ENABLED {
            return Ok(BatchReport::default());
        }
        if !self.archive_payload_indexes_ready()? {
            return Err(crate::CoreStoreError::new("the archive mover can't run yet: its indexes haven't been prepared; run the one-time index preparation first".into()));
        }
        let _sweep = self.archive_sweep.lock().unwrap_or_else(|e| e.into_inner());
        self.archive_payload_batch_prepared(crate::now_ms())
    }

    fn archive_payload_pass(
        &self,
        run_trim_done: &AtomicBool,
        read_candidates: bool,
    ) -> Result<BatchReport, crate::CoreStoreError> {
        // The store lease excludes other store writers. Serialize archive
        // publishers on this handle with the reference check and deletion.
        let mut sweep = self.archive_sweep.lock().unwrap_or_else(|e| e.into_inner());
        let now = crate::now_ms();
        let mut report = if read_candidates {
            self.archive_payload_batch_prepared(now)?
        } else {
            BatchReport::default()
        };
        // Advance one maintenance phase per tick, independent of mover work.
        report.maintenance_pending = if !run_trim_done.load(Ordering::Relaxed) {
            let trim = run_trim::step(self)?;
            if !trim.pending {
                // Completion is durable. Avoid an extra reader on each idle pass.
                run_trim_done.store(true, Ordering::Relaxed);
            }
            true
        } else {
            sweep.step(self, now)?
        };
        Ok(report)
    }

    fn archive_payload_batch_prepared(
        &self,
        now: i64,
    ) -> Result<BatchReport, crate::CoreStoreError> {
        let batch = self.with_read(|live| prepare_batch_at(live, BATCH_ROWS, BATCH_BYTES, now))?;
        if batch.candidates.is_empty() {
            return Ok(batch.report);
        }
        self.with_conn(|live| publish_batch(live, batch))
    }
}

/// Explicit test/rehearsal entry point; the serving path always honors the gate.
#[cfg(any(test, feature = "test-support"))]
pub fn move_batch(live: &Connection, rows: usize, bytes: usize) -> rusqlite::Result<BatchReport> {
    if rows == 0 || bytes == 0 {
        return Ok(BatchReport::default());
    }
    ensure_indexes(live)?;
    publish_batch(live, prepare_batch(live, rows, bytes)?)
}

#[cfg(test)]
mod tests;
