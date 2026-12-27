use std::path::Path;

use rusqlite::{params_from_iter, Connection, Transaction};

use super::classes::{Class, Key, CONFIG_KEYS, HERE_IN_BOTH_MODES, TABLES};

pub(super) fn attach_here(conn: &Connection, path: &Path) -> rusqlite::Result<()> {
    let path = std::path::absolute(path)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let uri = crate::doctor_schema::read_only_uri(path.as_os_str().as_encoded_bytes());
    conn.execute("ATTACH DATABASE ?1 AS restore_here", [&uri])?;
    let checked = (|| {
        if !conn.is_readonly("restore_here")? {
            return Err(rusqlite::Error::InvalidParameterName(
                "restore_here_not_read_only".into(),
            ));
        }
        conn.query_row(
            "SELECT 1 FROM restore_here.cortexkit_schema_version LIMIT 1",
            [],
            |_| Ok(()),
        )
    })();
    if checked.is_err() {
        let _ = detach_here(conn);
    }
    checked
}

pub(super) fn detach_here(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("DETACH DATABASE restore_here")
}

pub(super) fn gone(tx: &Transaction<'_>, this_computer: bool) -> rusqlite::Result<()> {
    for &table in tables(Class::Gone) {
        if this_computer && table == "bus_reader_position" {
            continue;
        }
        tx.execute(&format!("DELETE FROM main.{table}"), [])?;
    }
    if this_computer {
        crate::bus_reader_position::stage_rewinds(tx)?;
    }
    config(tx, Class::Gone, false)
}

pub(super) fn here(
    tx: &Transaction<'_>,
    attached: bool,
    this_computer: bool,
) -> rusqlite::Result<()> {
    for &table in tables(Class::Here) {
        if this_computer && !HERE_IN_BOTH_MODES.contains(&table) {
            continue;
        }
        tx.execute(&format!("DELETE FROM main.{table}"), [])?;
        if attached {
            copy_table(tx, table)?;
        }
    }
    if !this_computer {
        config(tx, Class::Here, attached)?;
    }
    Ok(())
}

fn tables(class: Class) -> impl Iterator<Item = &'static &'static str> {
    TABLES
        .iter()
        .filter(move |(kind, _)| *kind == class)
        .flat_map(|(_, names)| *names)
}

fn copy_table(tx: &Transaction<'_>, table: &str) -> rusqlite::Result<()> {
    // The store already here may predate a migrated table or column. Its
    // existing columns carry over by name; new ones take their schema defaults.
    let mut columns = tx.prepare(
        "SELECT dst.name FROM pragma_table_info(?1,'main') dst
         JOIN pragma_table_info(?1,'restore_here') src USING(name) ORDER BY dst.cid",
    )?;
    let columns = columns
        .query_map([table], |row| row.get::<_, String>(0))?
        .map(|column| column.map(|column| format!("\"{}\"", column.replace('"', "\"\""))))
        .collect::<rusqlite::Result<Vec<_>>>()?
        .join(",");
    if !columns.is_empty() {
        tx.execute(
            &format!(
                "INSERT INTO main.{table}({columns}) SELECT {columns} FROM restore_here.{table}"
            ),
            [],
        )?;
    }
    Ok(())
}

fn config(tx: &Transaction<'_>, class: Class, copy: bool) -> rusqlite::Result<()> {
    let mut predicates = Vec::new();
    let mut args = Vec::new();
    for &key in CONFIG_KEYS
        .iter()
        .filter(|(kind, _)| *kind == class)
        .flat_map(|(_, keys)| *keys)
    {
        match key {
            Key::Exact(value) => {
                predicates.push("key=?");
                args.push(value);
            }
            Key::Prefix(from, to) => {
                predicates.push("(key>=? AND key<?)");
                args.extend([from, to]);
            }
        }
    }
    let predicate = predicates.join(" OR ");
    tx.execute(
        &format!("DELETE FROM main.module_config WHERE {predicate}"),
        params_from_iter(&args),
    )?;
    if copy {
        tx.execute(
            &format!("INSERT INTO main.module_config(key,value_json,updated_at)
                      SELECT key,value_json,updated_at FROM restore_here.module_config WHERE {predicate}"),
            params_from_iter(&args),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_sqlite_uris_treat_windows_prefixes_and_unix_special_characters_as_paths() {
        use crate::doctor_schema::read_only_uri;

        for (path, expected) in [
            (
                r"C:\My Data\store.db",
                "file:C:%5CMy%20Data%5Cstore.db?mode=ro",
            ),
            (
                r"\\?\C:\My Data\store.db",
                "file:%5C%5C%3F%5CC:%5CMy%20Data%5Cstore.db?mode=ro",
            ),
            (
                r"\\?\UNC\server\share\store.db",
                "file:%5C%5C%3F%5CUNC%5Cserver%5Cshare%5Cstore.db?mode=ro",
            ),
            (
                "/db/été ?#%.db",
                "file:/db/%C3%A9t%C3%A9%20%3F%23%25.db?mode=ro",
            ),
        ] {
            assert_eq!(read_only_uri(path.as_bytes()), expected);
        }
    }

    #[test]
    fn restore_opens_the_real_store_at_its_canonical_path_read_only() {
        let root = crate::ScratchDir::new("restore-sqlite-uri");
        let path = root.join("été #%.db");
        let source = Connection::open(&path).unwrap();
        source
            .execute_batch(
                "CREATE TABLE cortexkit_schema_version (version INTEGER);
            INSERT INTO cortexkit_schema_version VALUES (123);",
            )
            .unwrap();
        drop(source);

        let target = Connection::open_in_memory().unwrap();
        attach_here(&target, &path.canonicalize().unwrap()).unwrap();
        assert!(target.is_readonly("restore_here").unwrap());
        let version: i64 = target
            .query_row(
                "SELECT version FROM restore_here.cortexkit_schema_version",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(version, 123);
        assert!(target
            .execute("DELETE FROM restore_here.cortexkit_schema_version", [])
            .is_err());
    }
}
