//! Byte-preserving source archives shared by persona revisions and role pins.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};

pub(crate) fn digest(source: &str) -> String {
    format!("{:x}", Sha256::digest(source.as_bytes()))
}

pub(crate) fn register(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "persona_source_sha256",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8
            | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| Ok(digest(&ctx.get::<String>(0)?)),
    )
}

pub(crate) fn put(conn: &Connection, source: &str) -> rusqlite::Result<String> {
    let hash = digest(source);
    conn.execute(
        "INSERT OR IGNORE INTO persona_source_content(digest, source_utf8) VALUES (?1, ?2)",
        params![hash, source],
    )?;
    Ok(hash)
}

pub(crate) fn optional_source(
    row: &rusqlite::Row<'_>,
    source_column: usize,
    digest_column: usize,
) -> rusqlite::Result<Option<String>> {
    let source: Option<String> = row.get(source_column)?;
    let hash: Option<String> = row.get(digest_column)?;
    if source.is_none() && hash.is_some() {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            source_column,
            rusqlite::types::Type::Null,
            format!("missing persona source digest {}", hash.unwrap()).into(),
        ));
    }
    Ok(source)
}

pub(crate) fn required_source(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<String> {
    row.get::<_, Option<String>>(column)?
        .ok_or_else(|| missing_required_source(column))
}

pub(crate) fn missing_required_source(column: usize) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Null,
        "missing persona source digest".into(),
    )
}

// Limit rows and source bytes per batch so hashing and freeing old source text
// do not hold the writer for the entire history. The last row may exceed the byte cap.
const BATCH_ROWS: usize = 32;
const BATCH_BYTES: usize = 1024 * 1024;

pub(crate) fn backfill_batch(conn: &Connection) -> rusqlite::Result<usize> {
    let mut batch = Vec::new();
    let mut bytes = 0;
    {
        let mut stmt = conn.prepare(
            "SELECT publication_order, composed_source_snapshot
             FROM role_good_revision_legacy ORDER BY publication_order LIMIT ?1",
        )?;
        let mut rows = stmt.query([crate::sql_int::bind(BATCH_ROWS)?])?;
        while let Some(row) = rows.next()? {
            let order: i64 = row.get(0)?;
            let source: String = row.get(1)?;
            bytes += source.len();
            let hash = digest(&source);
            batch.push((order, source, hash));
            if bytes >= BATCH_BYTES {
                break;
            }
        }
    }
    if batch.is_empty() {
        return Ok(0);
    }
    // Hashing happens before taking the writer lock. Publications and eviction
    // may remove a captured legacy row in the meantime; INSERT SELECT then does
    // nothing, so backfill cannot resurrect or overwrite that revision.
    let tx = conn.unchecked_transaction()?;
    for (order, source, hash) in &batch {
        tx.execute(
            "INSERT OR IGNORE INTO persona_source_content(digest, source_utf8)
             SELECT ?1, ?2 WHERE EXISTS
             (SELECT 1 FROM role_good_revision_legacy WHERE publication_order=?3)",
            params![hash, source, order],
        )?;
        tx.execute(
            "INSERT INTO role_good_revision
             (publication_order, role_id, resolution_scope, source_revision_hash,
              tier_hashes_json, contract_hash, rendered_digest, composed_source_digest, served_at)
             SELECT publication_order, role_id, resolution_scope, source_revision_hash,
                    tier_hashes_json, contract_hash, rendered_digest, ?2, served_at
             FROM role_good_revision_legacy WHERE publication_order=?1",
            params![order, hash],
        )?;
        tx.execute(
            "DELETE FROM role_good_revision_legacy WHERE publication_order=?1",
            [order],
        )?;
    }
    tx.commit()?;
    Ok(batch.len())
}

pub(crate) struct Backfill {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Backfill {
    pub(crate) fn start(conn: &Connection) -> rusqlite::Result<Option<Self>> {
        let pending: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM role_good_revision_legacy)",
            [],
            |row| row.get(0),
        )?;
        let Some(path) = conn.path().filter(|path| !path.is_empty()) else {
            return Ok(None);
        };
        if !pending {
            return Ok(None);
        }
        let path = path.to_owned();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let thread = std::thread::Builder::new().name("persona-source-backfill".into()).spawn(move || {
            let run = || -> rusqlite::Result<()> {
                let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
                crate::statement_cache::configure_statement_cache(&conn)?;
                conn.busy_timeout(Duration::from_millis(100))?;
                conn.pragma_update(None, "foreign_keys", true)?;
                while !stopping.load(Ordering::Relaxed) {
                    match backfill_batch(&conn) {
                        Ok(0) => break,
                        Ok(_) => {},
                        Err(rusqlite::Error::SqliteFailure(error, _))
                            if matches!(error.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {},
                        Err(error) => return Err(error),
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(())
            };
            if let Err(error) = run() {
                tracing::error!(%error, "persona source backfill stopped; next writable open will resume");
            }
        }).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        Ok(Some(Self {
            stop,
            thread: Some(thread),
        }))
    }
}

impl Drop for Backfill {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests;
