//! What a store from an older version lacks while it is open for reading only.

use rusqlite::{params, Connection};

/// Whether the store has `table`, and `column` in it if one is named. A read-only start
/// skips the migrations, so a read that has to work then must ask before it names
/// something that a migration of this version brings.
pub(crate) fn schema_has(
    conn: &Connection,
    table: &str,
    column: Option<&str>,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE ?2 IS NULL OR name=?2)",
        params![table, column],
        |row| row.get(0),
    )
}
