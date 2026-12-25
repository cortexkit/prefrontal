//! Byte-preserving source archives shared by persona revisions and role pins.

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

#[cfg(test)]
mod tests;
