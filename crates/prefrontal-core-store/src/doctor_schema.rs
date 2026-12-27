//! Read-only schema-version inspection for the module's doctor command.
//!
//! Migration files are ordered within independent namespaces. Comparing a stored
//! version with the largest file number would therefore miss most rollbacks, so
//! each namespace is compared with the end of its own migration chain.

use std::{collections::BTreeMap, path::Path};

use rusqlite::{Connection, OpenFlags};

use crate::baseline;

/// A store opened by the doctor without leases, migrations, or writable sidecars.
/// Keeping the connection here makes every SQLite operation a store-crate API.
pub struct DoctorStore {
    pub(crate) connection: Connection,
}

/// Open a SQLite file through a read-only, immutable URI. The caller checks for
/// WAL sidecars first; immutable mode then keeps the check from creating them.
pub fn open_immutable(path: &Path) -> rusqlite::Result<DoctorStore> {
    open_read_only(path, "&immutable=1")
}

/// Open a SQLite file whose last program left WAL sidecars behind. An ordinary
/// read-only connection also reads what is only in the `-wal` file. The caller
/// makes sure first that no program holds the store.
pub fn open_with_sidecars(path: &Path) -> rusqlite::Result<DoctorStore> {
    open_read_only(path, "")
}

pub(crate) fn read_only_uri(path: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut uri = String::from("file:");
    // Keep Windows backslashes escaped, including those in verbatim and UNC
    // paths. Literal leading slashes would make SQLite parse a URI authority.
    for &byte in path {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b':' | b'.' | b'_' | b'-') {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    uri.push_str("?mode=ro");
    uri
}

fn open_read_only(path: &Path, options: &str) -> rusqlite::Result<DoctorStore> {
    let mut uri = read_only_uri(path.as_os_str().as_encoded_bytes());
    uri.push_str(options);
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    Ok(DoctorStore { connection })
}

/// A recorded migration version this binary cannot serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewerSchema {
    pub namespace: String,
    pub recorded: i64,
    pub known: i64,
}

/// The highest version of every namespace this build knows, with the row that marks
/// the schema baseline itself.
pub fn expected_schema_versions() -> BTreeMap<&'static str, i64> {
    let mut expected: BTreeMap<_, _> = baseline::known_versions()
        .into_iter()
        .map(|(namespace, version)| (namespace, i64::from(version)))
        .collect();
    expected.insert(baseline::NAMESPACE, i64::from(baseline::VERSION));
    expected
}

/// Read each namespace's highest marker from an already opened immutable store.
/// Missing migration metadata describes an old or empty store, not a newer one.
/// A name this build doesn't know isn't newer either: an older store keeps the
/// names of parts that were removed since, and the open accepts them.
pub fn newer_schema_versions(store: &DoctorStore) -> rusqlite::Result<Vec<NewerSchema>> {
    let connection = &store.connection;
    let has_markers: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='cortexkit_schema_version')",
        [],
        |row| row.get(0),
    )?;
    if !has_markers {
        return Ok(Vec::new());
    }
    let expected = expected_schema_versions();
    let mut statement = connection.prepare(
        "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
    )?;
    let recorded = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(recorded
        .into_iter()
        .filter_map(|(namespace, recorded)| {
            let known = *expected.get(namespace.as_str())?;
            (recorded > known).then_some(NewerSchema {
                namespace,
                recorded,
                known,
            })
        })
        .collect())
}

/// Run SQLite's quick integrity check. Any error or non-ok row means the store
/// did not pass; an empty result is not a successful integrity proof.
pub fn quick_check_failed(store: &DoctorStore) -> rusqlite::Result<bool> {
    let rows = store
        .connection
        .prepare("PRAGMA quick_check")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.is_empty() || rows.iter().any(|row| row != "ok"))
}

/// Count every row SQLite's foreign-key checker returns, without retaining table
/// names, keys, or other stored values for the diagnostic document.
pub fn foreign_key_violations(store: &DoctorStore) -> rusqlite::Result<u64> {
    let mut statement = store.connection.prepare("PRAGMA foreign_key_check")?;
    let mut rows = statement.query([])?;
    let mut count = 0_u64;
    while rows.next()?.is_some() {
        count = count.saturating_add(1);
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, AlfonsoCoreStore};
    use prefrontal_test_support::ScratchDir;

    #[test]
    fn inventory_matches_a_complete_production_open() {
        let scratch = ScratchDir::new("doctor-schema-inventory");
        let store = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
            "doctor-schema-inventory",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let actual = store
            .with_conn(|connection| {
                let mut statement = connection.prepare(
                    "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
                )?;
                let versions = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                    })?
                    .collect::<rusqlite::Result<BTreeMap<_, _>>>();
                versions
            })
            .unwrap();
        let expected = expected_schema_versions()
            .into_iter()
            .map(|(namespace, version)| (namespace.to_owned(), version))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected);
    }
}
