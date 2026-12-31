//! SQLite operations for the stopped-module restore command.

use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use rusqlite::Connection;

use crate::{doctor_schema, open_production_copy, AlfonsoCoreStore, CoreStoreError};

pub type SqliteProgress = Arc<AtomicU64>;

pub(crate) fn track(conn: &mut Connection, progress: &SqliteProgress) -> rusqlite::Result<()> {
    const INTERVAL: i32 = 10_000;
    let progress = Arc::clone(progress);
    conn.progress_handler(
        INTERVAL,
        Some(move || {
            progress.fetch_add(INTERVAL as u64, Ordering::Relaxed);
            false
        }),
    )
}

pub fn open_staged(
    path: &str,
    progress: &SqliteProgress,
) -> Result<AlfonsoCoreStore, CoreStoreError> {
    open_production_copy(path, |descriptor| {
        AlfonsoCoreStore::open_restored_copy(descriptor, Some(progress))
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct Fonso {
    pub id: String,
    pub name: String,
}

#[derive(Default)]
pub struct DestinationFonsos {
    pub local: Vec<Fonso>,
    pub arrived: HashSet<String>,
    pub restored_from: Option<String>,
}

pub type QuickSessionNames = Vec<(String, String)>;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct BackupCounts {
    pub fonsos: Option<u64>,
    pub quick_sessions: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BackupStore {
    Newer,
    Readable {
        counts: BackupCounts,
        local_ids: HashSet<String>,
    },
}

const LOCAL_FONSOS: &str = concat!(
    "FROM agent a JOIN machine_binding m ON a.residence_machine_id=m.machine_id
         WHERE m.binding_kind='local' AND a.terminal_reason IS NULL AND a.role IN ",
    crate::agent_registry::head_roles_sql!(),
);

/// See the current WAL, including commits not checkpointed into the database.
pub fn here(path: &Path) -> rusqlite::Result<Vec<Fonso>> {
    let conn = open_here(path)?;
    read_here(&conn)
}

pub fn destination_fonsos(path: &Path) -> rusqlite::Result<DestinationFonsos> {
    read_destination(&open_here(path)?)
}

pub fn quick_sessions_here(path: &Path) -> rusqlite::Result<QuickSessionNames> {
    read_quick_sessions(&open_here(path)?, Some(i64::MIN))
}

pub fn destination_since(
    path: &Path,
    since_ms: u64,
) -> rusqlite::Result<(DestinationFonsos, QuickSessionNames)> {
    read_destination_since(&open_here(path)?, since_ms)
}

fn read_destination_since(
    conn: &Connection,
    since_ms: u64,
) -> rusqlite::Result<(DestinationFonsos, QuickSessionNames)> {
    Ok((
        read_destination(conn)?,
        read_quick_sessions(conn, i64::try_from(since_ms).ok())?,
    ))
}

fn read_quick_sessions(
    conn: &Connection,
    since_ms: Option<i64>,
) -> rusqlite::Result<QuickSessionNames> {
    if !has_table(conn, "quick_sessions")? {
        return Ok(Vec::new());
    }
    // The destination may still be on a version without a person's title.
    let title = if crate::older_schema::schema_has(conn, "quick_sessions", Some("person_title"))? {
        "coalesce(person_title, title, '')"
    } else {
        "coalesce(title, '')"
    };
    let mut stmt = conn.prepare(&format!(
        "SELECT id, {title} FROM quick_sessions
          WHERE delete_step=0 AND (created_at_ms<=0 OR created_at_ms>=?1) ORDER BY id",
    ))?;
    let rows = stmt.query_map([since_ms], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

pub fn backup_quick_session_ids(path: &Path) -> rusqlite::Result<HashSet<String>> {
    let backup = doctor_schema::open_immutable(path)?;
    if !has_table(&backup.connection, "quick_sessions")? {
        return Ok(HashSet::new());
    }
    let mut stmt = backup.connection.prepare("SELECT id FROM quick_sessions")?;
    let rows = stmt.query_map([], |row| row.get(0))?;
    rows.collect()
}

impl AlfonsoCoreStore {
    pub fn restore_here(&self) -> Result<DestinationFonsos, CoreStoreError> {
        self.with_read(read_destination)
    }

    pub fn restore_here_since(
        &self,
        since_ms: u64,
    ) -> Result<(DestinationFonsos, QuickSessionNames), CoreStoreError> {
        self.with_read(|conn| read_destination_since(conn, since_ms))
    }
}

fn read_destination(conn: &Connection) -> rusqlite::Result<DestinationFonsos> {
    let local = read_here(conn)?;
    let marker = if has_table(conn, "module_config")? {
        crate::restored::read_marker(conn)?
    } else {
        None
    };
    let arrived = incoming_cuts(conn)?
        .into_iter()
        .filter(|(cut, _)| !marker.as_ref().is_some_and(|m| m.arrivals.contains(cut)))
        .map(|(_, agent)| agent)
        .collect();
    Ok(DestinationFonsos {
        local,
        arrived,
        restored_from: marker.map(|m| m.old_machine_id),
    })
}

pub(crate) fn incoming_cuts(conn: &Connection) -> rusqlite::Result<Vec<(String, String)>> {
    if !has_table(conn, "agent_move_incoming")? {
        return Ok(Vec::new());
    }
    conn.prepare(
        "SELECT cut_id, agent_id FROM agent_move_incoming WHERE phase IN ('done','adopting')",
    )?
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect()
}

fn has_table(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1 AND type='table')",
        [name],
        |row| row.get(0),
    )
}

fn read_here(conn: &Connection) -> rusqlite::Result<Vec<Fonso>> {
    let mut statement = conn.prepare(&format!(
        "SELECT a.agent_id, a.name {LOCAL_FONSOS} ORDER BY a.agent_id"
    ))?;
    let rows = statement.query_map([], |row| {
        Ok(Fonso {
            id: row.get(0)?,
            name: row.get(1)?,
        })
    })?;
    rows.collect()
}

fn open_here(path: &Path) -> rusqlite::Result<Connection> {
    let sidecar = |suffix| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        Path::new(&name)
            .try_exists()
            .map_err(|_| rusqlite::Error::InvalidPath(name.into()))
    };
    // A read-only SQLite connection can create WAL sidecars. Do not let a
    // preview change the folder, or hide commits that are still in the WAL.
    let store = if sidecar("-wal")? {
        if !sidecar("-shm")? {
            return Err(rusqlite::Error::InvalidQuery);
        }
        doctor_schema::open_with_sidecars(path)?
    } else if sidecar("-journal")? {
        doctor_schema::open_with_sidecars(path)?
    } else {
        doctor_schema::open_immutable(path)?
    };
    Ok(store.connection)
}

pub fn has_restored_run(path: &Path, run: &str) -> rusqlite::Result<bool> {
    has_restored_identity(path, run, None)
}

pub fn has_restored_identity(
    path: &Path,
    run: &str,
    document_sha256: Option<&str>,
) -> rusqlite::Result<bool> {
    let conn = open_here(path)?;
    if !has_table(&conn, "module_config")? {
        return Ok(false);
    }
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM module_config WHERE key='restored'
         AND json_extract(value_json,'$.run')=?1
         AND json_extract(value_json,'$.document_sha256') IS ?2)",
        rusqlite::params![run, document_sha256],
        |row| row.get(0),
    )
}

fn local_ids(conn: &Connection) -> rusqlite::Result<HashSet<String>> {
    conn.prepare(&format!("SELECT a.agent_id {LOCAL_FONSOS}"))?
        .query_map([], |row| row.get(0))?
        .collect()
}

pub fn staged_local_ids(store: &AlfonsoCoreStore) -> Result<HashSet<String>, CoreStoreError> {
    store.with_conn(local_ids)
}

/// Engram's page-db entry is a standalone snapshot, with no WAL to read or create.
pub fn backup(path: &Path) -> rusqlite::Result<BackupStore> {
    let store = doctor_schema::open_immutable(path)?;
    if !doctor_schema::newer_schema_versions(&store)?.is_empty() {
        return Ok(BackupStore::Newer);
    }
    Ok(inspect_backup(&store.connection))
}

pub fn backup_is_newer(path: &Path) -> rusqlite::Result<bool> {
    Ok(!doctor_schema::newer_schema_versions(&doctor_schema::open_immutable(path)?)?.is_empty())
}

pub fn advertised_formats_are_newer(formats: &BTreeMap<String, u64>) -> bool {
    // The release manifest uses one number for store.db across all namespaces.
    formats.get("store.db").is_some_and(|&recorded| {
        crate::baseline::known_versions()
            .into_values()
            .max()
            .is_some_and(|known| recorded > u64::from(known))
    }) || formats.get("archive.db").is_some_and(|&recorded| {
        recorded > u64::from(crate::payload_archive::ARCHIVE_FORMAT_VERSION)
    })
}

pub fn archive_is_newer(path: &Path) -> rusqlite::Result<bool> {
    let archive = doctor_schema::open_immutable(path)?;
    let version: i64 = archive
        .connection
        .pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version > i64::from(crate::payload_archive::ARCHIVE_FORMAT_VERSION))
}

fn inspect_backup(conn: &Connection) -> BackupStore {
    BackupStore::Readable {
        counts: BackupCounts {
            fonsos: conn
                .query_row(&format!("SELECT COUNT(*) {LOCAL_FONSOS}"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .ok()
                .and_then(|count| u64::try_from(count).ok()),
            quick_sessions: conn
                .query_row("SELECT COUNT(*) FROM quick_sessions", [], |row| {
                    row.get::<_, i64>(0)
                })
                .ok()
                .and_then(|count| u64::try_from(count).ok()),
        },
        local_ids: local_ids(conn).unwrap_or_default(),
    }
}

/// Verify both databases before publishing either. The caller drops the store
/// next, letting SQLite remove its checkpointed WAL and shared memory files.
pub fn finish_staged(
    store: AlfonsoCoreStore,
    archive_path: &Path,
    progress: &SqliteProgress,
) -> Result<(), CoreStoreError> {
    if !store.with_conn(|conn| Ok(is_sound(conn)? && checkpoint(conn)?))? {
        return Err(CoreStoreError::new(
            "store integrity check or checkpoint failed".into(),
        ));
    }
    if let Some(archive) = &store._archive_keeper {
        let mut archive = archive.lock().unwrap_or_else(|error| error.into_inner());
        // The live archive keeps its WAL available for backup capture. Release
        // that setting only on the staged copy so closing it removes the sidecars.
        let result = track(&mut archive, progress)
            .and_then(|()| crate::payload_archive::set_wal_persistence(&archive, false))
            .and_then(|()| checkpoint(&archive));
        // Its content was compared with the backup's digest and nothing here writes to it.
        // Reading all of it again takes longer than the rest of a large restore.
        if !matches!(result, Ok(true)) {
            return Err(CoreStoreError::new("archive checkpoint failed".into()));
        }
    } else if archive_path.exists() {
        // The ordinary open can run without an archive that it does not yet
        // reference; restore must not silently publish an unreadable copy.
        return Err(CoreStoreError::new("archive could not be opened".into()));
    }
    Ok(())
}

fn is_sound(conn: &Connection) -> rusqlite::Result<bool> {
    let checks = conn
        .prepare("PRAGMA quick_check")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut broken = conn.prepare("PRAGMA foreign_key_check")?;
    let sound = checks == ["ok"] && broken.query([])?.next()?.is_none();
    Ok(sound)
}

fn checkpoint(conn: &Connection) -> rusqlite::Result<bool> {
    let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
    Ok(busy == 0)
}
