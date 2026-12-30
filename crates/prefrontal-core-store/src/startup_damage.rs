//! SQLite damage reported while opening the module's own databases.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use cortexkit_store::{sqlite_error_is_damaged, StoreError};
use rusqlite::{config::DbConfig, Connection, OpenFlags};

use crate::{baseline, doctor_schema, payload_archive, CoreStoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Database {
    Store,
    Archive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupDamage {
    pub database: Database,
    /// The shared store error preserves the classification but drops the number.
    pub sqlite_code: Option<i32>,
}

impl StartupDamage {
    pub(crate) fn from_sqlite(database: Database, error: &rusqlite::Error) -> Option<Self> {
        if !sqlite_error_is_damaged(error) {
            return None;
        }
        Some(Self {
            database,
            sqlite_code: error.sqlite_error().map(|error| error.extended_code),
        })
    }

    pub(crate) fn from_store_error(error: &StoreError) -> Option<Self> {
        error.is_damaged().then_some(Self {
            database: Database::Store,
            sqlite_code: None,
        })
    }
}

impl CoreStoreError {
    pub fn startup_damage(&self) -> Option<StartupDamage> {
        self.startup_damage
    }

    pub(crate) fn opening_domain(error: StoreError) -> Self {
        Self {
            startup_damage: StartupDamage::from_store_error(&error),
            ..Self::new(error.to_string())
        }
    }

    pub(crate) fn with_startup_sqlite_damage(
        mut self,
        database: Database,
        error: &rusqlite::Error,
    ) -> Self {
        self.startup_damage = StartupDamage::from_sqlite(database, error);
        self
    }
}

pub(crate) fn read_only_error(error: rusqlite::Error) -> CoreStoreError {
    CoreStoreError::new(error.to_string()).with_startup_sqlite_damage(Database::Store, &error)
}

/// A schema read, not an integrity scan. Missing or inaccessible files, locks,
/// and all other failures are left for the normal opener to handle.
pub fn probe(store: &Path, archive_required_if_published: bool) -> Option<StartupDamage> {
    let result = with_read_only(store, |live| {
        read_schema(live)?;
        if !archive_required_if_published || !payload_archive::references_published(live)? {
            return Ok(None);
        }
        let archive = payload_archive::archive_path(live)?;
        let damage = with_read_only(&archive, |archive| {
            let format: i64 = archive.pragma_query_value(None, "user_version", |row| row.get(0))?;
            if format <= i64::from(payload_archive::ARCHIVE_FORMAT_VERSION) {
                read_schema(archive)?;
            }
            Ok(())
        })
        .err()
        .and_then(|error| StartupDamage::from_sqlite(Database::Archive, &error));
        // An incompatible store is refused before normal startup gets to its archive.
        if damage.is_some()
            && matches!(
                baseline::classify(live)?,
                baseline::State::Ahead(_) | baseline::State::Behind(_)
            )
        {
            return Ok(None);
        }
        Ok(damage)
    });
    match result {
        Ok(damage) => damage,
        Err(error) => StartupDamage::from_sqlite(Database::Store, &error),
    }
}

fn with_read_only<T>(
    path: &Path,
    read: impl Fn(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let io = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let path = path.canonicalize().map_err(io)?;
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    let wal = PathBuf::from(wal);
    let with_wal = wal.try_exists().map_err(io)?;
    let result = open_read_only(&path, with_wal).and_then(|connection| read(&connection));
    if !with_wal && wal.try_exists().map_err(io)? {
        // A writer may have opened a WAL since the immutable reader started.
        return open_read_only(&path, true).and_then(|connection| read(&connection));
    }
    result
}

fn open_read_only(path: &Path, with_wal: bool) -> rusqlite::Result<Connection> {
    let mut uri = doctor_schema::read_only_uri(path.as_os_str().as_encoded_bytes());
    // Read committed WAL frames if there is a WAL; do not write its WAL index.
    // Without a WAL, immutable mode stops SQLite from creating sidecars for a
    // closed WAL-mode database. Neither mode creates or checkpoints the DB.
    uri.push_str(if with_wal {
        "&readonly_shm=1"
    } else {
        "&immutable=1"
    });
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.busy_timeout(Duration::ZERO)?;
    Ok(connection)
}

fn read_schema(connection: &Connection) -> rusqlite::Result<()> {
    connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
}

#[cfg(test)]
mod tests;
