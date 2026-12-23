//! Check a copy of a store against the store schema baseline.
//!
//! Usage:
//!   store_baseline check <COPY_DB>
//!     Name the migration history the baseline was generated from, classify
//!     the copy against the baseline, open it with the production open, and
//!     report what the open changed: namespace versions it recorded, schema
//!     objects, and tables whose rows changed.
//!
//! This is a binary rather than an example because examples link the store
//! with its `fault-seams` and `test-support` features, which change how it
//! opens stores; a binary links it as production does. Never
//! point `check` at a live store: make a copy with
//! `sqlite3 -readonly <live store.db> "VACUUM INTO '<COPY_DB>'"`, and copy
//! the live `archive.db` next to it.
use prefrontal_core_store::baseline::{self, snapshot, State};
use prefrontal_core_store::{open_production_copy, AlfonsoCoreStore};
use rusqlite::{Connection, OpenFlags};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[path = "../../examples/support/live_stores.rs"]
mod live_stores;

type Error = Box<dyn std::error::Error>;

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [command, path] if command == "check" => check(Path::new(path)),
        _ => Err("usage: store_baseline check <COPY_DB>".into()),
    }
}

/// Per-table digests of every row, so a large store copy is compared without
/// holding its rows.
fn table_digests(conn: &Connection) -> Result<BTreeMap<String, blake3::Hash>, Error> {
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut digests = BTreeMap::new();
    for table in tables {
        let mut hasher = blake3::Hasher::new();
        let mut statement =
            conn.prepare(&format!("SELECT * FROM \"{}\"", table.replace('"', "\"\"")))?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            for index in 0..columns {
                let value: rusqlite::types::Value = row.get(index)?;
                hasher.update(snapshot::literal(&value).as_bytes());
                hasher.update(b"\x1f");
            }
            hasher.update(b"\x1e");
        }
        digests.insert(table, hasher.finalize());
    }
    Ok(digests)
}

fn schema_objects(conn: &Connection) -> Result<BTreeSet<(String, String, String)>, Error> {
    Ok(conn
        .prepare("SELECT type, name, coalesce(sql, '') FROM sqlite_schema")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn versions(conn: &Connection) -> Result<BTreeSet<(String, u32, i64)>, Error> {
    Ok(conn
        .prepare("SELECT namespace, version, applied_at_unix FROM cortexkit_schema_version")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

struct Observed {
    versions: BTreeSet<(String, u32, i64)>,
    objects: BTreeSet<(String, String, String)>,
    digests: BTreeMap<String, blake3::Hash>,
}

fn observe(path: &Path) -> Result<Observed, Error> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    Ok(Observed {
        versions: versions(&conn)?,
        objects: schema_objects(&conn)?,
        digests: table_digests(&conn)?,
    })
}

fn check(path: &Path) -> Result<(), Error> {
    let path: PathBuf = path.canonicalize()?;
    if live_stores::paths().any(|live| live == path) {
        return Err("refusing the live store; check a VACUUM INTO copy".into());
    }
    let state = baseline::classify(&Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?)?;
    println!(
        "baseline {}: generated from {}",
        baseline::VERSION,
        baseline::SOURCE
    );
    match &state {
        State::Fresh => println!("baseline state: fresh (no schema); the open would load the baseline"),
        State::Marked => println!("baseline state: already marked at the baseline"),
        State::AtBaseline => println!(
            "baseline state: every namespace is at its baseline version; the open should only record the baseline"
        ),
        State::Behind(mismatches) | State::Ahead(mismatches) => {
            let kind = if matches!(state, State::Behind(_)) { "behind" } else { "ahead" };
            println!("baseline state: {kind}; {} namespace(s) differ:", mismatches.len());
            for mismatch in mismatches {
                println!(
                    "  {}: store {} baseline {}",
                    mismatch.namespace, mismatch.recorded, mismatch.baseline
                );
            }
        }
    }
    let before = observe(&path)?;
    let opened = open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open_cut_release);
    let store = match opened {
        Ok(store) => store,
        Err(error) => {
            println!("production open refused the store: {error}");
            return Err("the production open refused the store".into());
        }
    };
    drop(store);
    let after = observe(&path)?;
    let added: Vec<_> = after.versions.difference(&before.versions).collect();
    let removed: Vec<_> = before.versions.difference(&after.versions).collect();
    println!("namespace versions recorded by the open: {added:?}");
    if !removed.is_empty() {
        println!("namespace version rows removed by the open: {removed:?}");
    }
    let objects_added: Vec<_> = after.objects.difference(&before.objects).collect();
    let objects_removed: Vec<_> = before.objects.difference(&after.objects).collect();
    for (kind, name, _) in &objects_added {
        println!("schema object added or changed: {kind} {name}");
    }
    for (kind, name, _) in &objects_removed {
        println!("schema object removed or changed: {kind} {name}");
    }
    let changed: Vec<&String> = after
        .digests
        .iter()
        .filter(|(table, digest)| before.digests.get(*table) != Some(*digest))
        .map(|(table, _)| table)
        .collect();
    println!("tables whose rows changed during the open (boot maintenance included): {changed:?}");
    let only_baseline = added.len() == 1
        && added[0].0 == baseline::NAMESPACE
        && added[0].1 == baseline::VERSION
        && removed.is_empty();
    match state {
        State::AtBaseline
            if only_baseline && objects_added.is_empty() && objects_removed.is_empty() =>
        {
            println!("result: passed; the open recorded only the baseline and changed no schema");
            Ok(())
        }
        State::Marked if added.is_empty() && removed.is_empty() => {
            println!("result: passed; the store was already marked and the open recorded nothing");
            Ok(())
        }
        _ => Err("result: failed; see the report above".into()),
    }
}
