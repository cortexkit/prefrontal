//! Comparable snapshots of a store's header pragmas, schema objects and
//! rows, so a store can be checked against the schema the baseline was
//! generated from (`migrations/fixtures/baseline_schema_snapshot.txt`).

use rusqlite::types::Value;
use rusqlite::Connection;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

/// Marks a snapshot cell holding a birth time or random token.
pub const BIRTH: &str = "<birth>";

/// Pragmas stored in the database header, which a baseline must not change.
const HEADER_PRAGMAS: [&str; 5] = [
    "application_id",
    "auto_vacuum",
    "encoding",
    "page_size",
    "user_version",
];

/// One schema object as `sqlite_schema` records it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Object {
    pub kind: String,
    pub name: String,
    pub table: String,
    pub sql: String,
}

/// A store's header pragmas, schema objects and rows, comparable across stores.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub pragmas: BTreeMap<String, String>,
    pub objects: BTreeSet<Object>,
    /// Each table's rows, cells rendered as SQL literals (or [`BIRTH`]).
    pub rows: BTreeMap<String, Vec<Vec<String>>>,
}

/// The storage library creates and maintains its own `cortexkit_*` tables.
/// Of those, only the migration version rows belong to the baseline.
fn library_table(name: &str) -> bool {
    name.starts_with("cortexkit_") && name != "cortexkit_schema_version"
}

fn objects_in_order(conn: &Connection) -> rusqlite::Result<Vec<Object>> {
    conn.prepare(
        "SELECT type, name, tbl_name, sql FROM sqlite_schema
         WHERE sql IS NOT NULL ORDER BY rowid",
    )?
    .query_map([], |row| {
        Ok(Object {
            kind: row.get(0)?,
            name: row.get(1)?,
            table: row.get(2)?,
            sql: row.get(3)?,
        })
    })?
    .collect()
}

/// Tables whose rows a snapshot or the baseline carries, in creation order.
fn data_tables(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    Ok(conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY rowid")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|name| !library_table(name))
        .collect())
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A table's writable columns and its rows, ordered by every column so two
/// stores list matching rows at the same positions.
fn table_rows(conn: &Connection, table: &str) -> rusqlite::Result<(Vec<String>, Vec<Vec<Value>>)> {
    // table_xinfo's `hidden` is 0 for ordinary columns; generated columns
    // cannot be inserted and are recomputed from the others.
    let columns: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_xinfo(?1) WHERE hidden = 0 ORDER BY cid")?
        .query_map([table], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let list = columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let order = (1..=columns.len())
        .map(|index| index.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let mut statement = conn.prepare(&format!(
        "SELECT {list} FROM {} ORDER BY {order}",
        quote_identifier(table)
    ))?;
    let rows = statement
        .query_map([], |row| {
            (0..columns.len())
                .map(|index| row.get::<_, Value>(index))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((columns, rows))
}

/// Render a value as an SQL literal.
pub fn literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => format!("{value:?}"),
        Value::Text(value) => format!("'{}'", value.replace('\'', "''")),
        Value::Blob(bytes) => {
            let mut hex = String::with_capacity(bytes.len() * 2 + 3);
            hex.push_str("X'");
            for byte in bytes {
                let _ = write!(hex, "{byte:02X}");
            }
            hex.push('\'');
            hex
        }
    }
}

/// Snapshot a store's header pragmas, schema objects and rows. The storage
/// library's own tables, other than the migration versions, are left out.
pub fn snapshot(conn: &Connection) -> rusqlite::Result<Snapshot> {
    let mut snapshot = Snapshot::default();
    for pragma in HEADER_PRAGMAS {
        let value: Value = conn.query_row(&format!("PRAGMA {pragma}"), [], |row| row.get(0))?;
        snapshot.pragmas.insert(pragma.to_owned(), literal(&value));
    }
    snapshot.objects = objects_in_order(conn)?
        .into_iter()
        .filter(|object| !library_table(&object.table))
        .collect();
    for table in data_tables(conn)? {
        let (_, rows) = table_rows(conn, &table)?;
        snapshot.rows.insert(
            table,
            rows.iter()
                .map(|row| row.iter().map(literal).collect())
                .collect(),
        );
    }
    Ok(snapshot)
}

fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

impl Snapshot {
    /// Parse the text form used by `migrations/fixtures/baseline_schema_snapshot.txt`.
    pub fn from_text(text: &str) -> Result<Self, String> {
        let mut snapshot = Snapshot::default();
        let mut table: Option<String> = None;
        for (number, line) in text.lines().enumerate() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split('\t').collect();
            match fields.as_slice() {
                ["pragma", name, value] => {
                    snapshot
                        .pragmas
                        .insert((*name).to_owned(), (*value).to_owned());
                }
                ["object", kind, name, on, sql] => {
                    snapshot.objects.insert(Object {
                        kind: (*kind).to_owned(),
                        name: unescape(name),
                        table: unescape(on),
                        sql: unescape(sql),
                    });
                }
                ["table", name] => {
                    let name = unescape(name);
                    snapshot.rows.insert(name.clone(), Vec::new());
                    table = Some(name);
                }
                ["row", cells @ ..] => {
                    let table = table
                        .as_ref()
                        .ok_or_else(|| format!("line {}: row before any table", number + 1))?;
                    snapshot
                        .rows
                        .get_mut(table)
                        .expect("table line inserted it")
                        .push(cells.iter().map(|cell| unescape(cell)).collect());
                }
                _ => return Err(format!("line {}: unrecognized record", number + 1)),
            }
        }
        Ok(snapshot)
    }

    /// Every difference between this expected snapshot and `actual`, where a
    /// [`BIRTH`] cell here matches any value.
    pub fn differences(&self, actual: &Snapshot) -> Vec<String> {
        let mut out = Vec::new();
        if self.pragmas != actual.pragmas {
            out.push(format!(
                "pragmas: expected {:?}, found {:?}",
                self.pragmas, actual.pragmas
            ));
        }
        for object in self.objects.difference(&actual.objects) {
            out.push(format!(
                "missing or changed {} {}: {}",
                object.kind, object.name, object.sql
            ));
        }
        for object in actual.objects.difference(&self.objects) {
            out.push(format!(
                "unexpected {} {}: {}",
                object.kind, object.name, object.sql
            ));
        }
        let tables: BTreeSet<&String> = self.rows.keys().chain(actual.rows.keys()).collect();
        for table in tables {
            let empty = Vec::new();
            let expected = self.rows.get(table).unwrap_or(&empty);
            let found = actual.rows.get(table).unwrap_or(&empty);
            if expected.len() != found.len() {
                out.push(format!(
                    "table {table}: expected {} row(s), found {}",
                    expected.len(),
                    found.len()
                ));
                continue;
            }
            for (index, (want, have)) in expected.iter().zip(found).enumerate() {
                let matches = want.len() == have.len()
                    && want
                        .iter()
                        .zip(have)
                        .all(|(want, have)| want == BIRTH || want == have);
                if !matches {
                    out.push(format!(
                        "table {table} row {index}: expected {want:?}, found {have:?}"
                    ));
                }
            }
        }
        out
    }
}
