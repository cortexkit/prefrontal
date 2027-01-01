use super::*;

#[test]
fn archive_preflight_sees_publication_in_an_open_wal() {
    let scratch = prefrontal_test_support::ScratchDir::new("archive-preflight-wal");
    let store = scratch.path().join("store.db");
    std::fs::write(store.with_file_name("archive.db"), b"not a database").unwrap();
    let writer = Connection::open(&store).unwrap();
    writer.execute_batch("CREATE TABLE payload_archive_state (singleton INTEGER PRIMARY KEY, references_published INTEGER); INSERT INTO payload_archive_state VALUES (1, 0);").unwrap();
    writer
        .execute_batch(
            "CREATE TABLE cortexkit_schema_version (namespace TEXT PRIMARY KEY, version INTEGER);",
        )
        .unwrap();
    writer
        .execute(
            "INSERT INTO cortexkit_schema_version VALUES (?1, ?2)",
            (baseline::NAMESPACE, baseline::VERSION),
        )
        .unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    writer
        .execute(
            "UPDATE payload_archive_state SET references_published=1",
            [],
        )
        .unwrap();

    assert_eq!(
        probe(&store, true),
        Some(StartupDamage {
            database: Database::Archive,
            sqlite_code: Some(rusqlite::ffi::SQLITE_NOTADB),
        })
    );
}

#[test]
fn the_normal_open_keeps_damage_reported_after_the_schema_probe() {
    let scratch = prefrontal_test_support::ScratchDir::new("damage-in-migration-versions");
    let store = scratch.path().join("store.db");
    let db = Connection::open(&store).unwrap();
    db.execute_batch("CREATE TABLE cortexkit_schema_version (namespace TEXT PRIMARY KEY, version INTEGER, applied_at_unix INTEGER); INSERT INTO cortexkit_schema_version VALUES ('baseline', 1, 0);").unwrap();
    let page: u32 = db
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='cortexkit_schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let size: u32 = db
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    drop(db);
    let mut bytes = std::fs::read(&store).unwrap();
    bytes[((page - 1) * size) as usize] = 0;
    std::fs::write(&store, bytes).unwrap();
    assert_eq!(
        probe(&store, true),
        None,
        "the corrupted page holds version rows, not schema"
    );

    let descriptor = crate::production_descriptor(store.to_string_lossy());
    let error = crate::AlfonsoCoreStore::open_cut_release(&descriptor)
        .err()
        .expect("the version table cannot be read");
    assert_eq!(
        error.startup_damage().map(|damage| damage.database),
        Some(Database::Store),
        "{error}"
    );
}

#[test]
fn a_log_without_its_database_is_damage_and_stays() {
    let scratch = prefrontal_test_support::ScratchDir::new("log-without-database");
    let store = scratch.path().join("store.db");
    let log = scratch.path().join("store.db-wal");
    let writer = Connection::open(&store).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer
        .execute_batch("CREATE TABLE kept (id INTEGER PRIMARY KEY)")
        .unwrap();
    let newest = std::fs::read(&log).unwrap();
    drop(writer);
    std::fs::remove_file(&store).unwrap();
    std::fs::write(&log, &newest).unwrap();

    let error = crate::AlfonsoCoreStore::open_cut_release(&crate::production_descriptor(
        store.to_string_lossy(),
    ))
    .err()
    .expect("an empty database would hide the lost one");
    assert_eq!(
        error.startup_damage().map(|damage| damage.database),
        Some(Database::Store),
        "{error}"
    );
    assert_eq!(std::fs::read(&log).unwrap(), newest);
}
