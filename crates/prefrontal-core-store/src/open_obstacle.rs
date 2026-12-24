//! What kept a store from opening although nothing says it is damaged.

use cortexkit_lease::LeaseError;
use cortexkit_store::StoreError;

/// A reason that lies outside the store and can pass by itself. A start that
/// failed for one of these says nothing about what the store holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenObstacle {
    /// Another program holds the store's lease or its write lock.
    Held,
    /// The disk is full.
    DiskFull,
    /// The file or its folder can't be opened or written.
    NoAccess,
}

impl OpenObstacle {
    pub(crate) fn of_store_error(error: &StoreError) -> Option<Self> {
        match error {
            StoreError::Lease(LeaseError::Held { .. }) => Some(Self::Held),
            // Both come from preparing the folder and its lease file, before
            // SQLite reads the store.
            StoreError::Lease(LeaseError::Io(error)) | StoreError::Io(error) => {
                Some(match error.kind() {
                    std::io::ErrorKind::StorageFull => Self::DiskFull,
                    _ => Self::NoAccess,
                })
            }
            StoreError::StorageFull(_) => Some(Self::DiskFull),
            StoreError::Backend(message) | StoreError::Migration(message) => Self::of_text(message),
            _ => None,
        }
    }

    /// The reason an already rendered failure ends with. The store library and
    /// the later steps of a start keep only a driver error's text, which is
    /// SQLite's own fixed text for the result code.
    pub fn of_text(message: &str) -> Option<Self> {
        let ends = |text: &str| message.ends_with(text);
        if ends("database is locked") || ends("database table is locked") {
            Some(Self::Held)
        } else if ends("database or disk is full") {
            Some(Self::DiskFull)
        // The driver adds the path to the text of a file it couldn't open.
        } else if ends("attempt to write a readonly database")
            || message.contains("unable to open database file")
        {
            Some(Self::NoAccess)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlites_own_texts_are_the_ones_recognised() {
        let scratch = prefrontal_test_support::ScratchDir::new("open-obstacle");
        let path = scratch.join("store.db");
        let holder = rusqlite::Connection::open(&path).unwrap();
        holder
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(v); BEGIN IMMEDIATE")
            .unwrap();
        let writer = rusqlite::Connection::open(&path).unwrap();
        writer.busy_timeout(std::time::Duration::ZERO).unwrap();
        let held = writer.execute_batch("BEGIN IMMEDIATE").unwrap_err();
        holder.execute_batch("ROLLBACK").unwrap();

        writer
            .execute_batch("PRAGMA max_page_count=1; CREATE TABLE more(v)")
            .unwrap_or(());
        let full = writer
            .execute_batch(
                "CREATE TABLE full_disk(v); INSERT INTO full_disk VALUES(zeroblob(1000000))",
            )
            .unwrap_err();

        let reader = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let readonly = reader.execute_batch("CREATE TABLE no(v)").unwrap_err();
        let missing = rusqlite::Connection::open(scratch.join("no-folder/store.db")).unwrap_err();
        let garbage = scratch.join("garbage.db");
        std::fs::write(&garbage, vec![b'x'; 8192]).unwrap();
        let damaged = rusqlite::Connection::open(&garbage)
            .unwrap()
            .execute_batch("SELECT * FROM sqlite_schema")
            .unwrap_err();

        for (error, expected) in [
            (held, Some(OpenObstacle::Held)),
            (full, Some(OpenObstacle::DiskFull)),
            (readonly, Some(OpenObstacle::NoAccess)),
            (missing, Some(OpenObstacle::NoAccess)),
            (damaged, None),
        ] {
            let text = format!("namespace 'ask' migration 5: {error}");
            assert_eq!(OpenObstacle::of_text(&text), expected, "{text}");
        }
    }

    #[test]
    fn a_refused_migration_is_no_obstacle() {
        for message in [
            "store_ahead: namespace flows is at version 9 but this binary knows only up to 8",
            "migration: namespace 'ask' migration 54: no such table: ask_requests",
            "database disk image is malformed",
        ] {
            assert_eq!(OpenObstacle::of_text(message), None, "{message}");
        }
    }
}
