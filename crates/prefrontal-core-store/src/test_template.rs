use super::{
    copy_migrated_template_for_tests, copy_test_template, dev_descriptor, AlfonsoCoreStore,
    ScratchDir, TestTemplateMode,
};
use rusqlite::Connection;

fn schema(connection: &Connection) -> Vec<(String, String, String, Option<String>)> {
    connection
        .prepare("SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name")
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn copied_template_is_standalone_and_matches_fresh_schema() {
    let root = ScratchDir::new("template-standalone");
    let target = root.path().join("copied.db");
    let descriptor = dev_descriptor("template-standalone-copy", target.to_string_lossy());
    assert!(copy_migrated_template_for_tests(&descriptor).unwrap());
    assert!(!target.with_extension("db-wal").exists());
    assert!(!target.with_extension("db-shm").exists());
    let copy = Connection::open(&target).unwrap();
    let integrity: String = copy
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    assert_eq!(
        copy.query_row("SELECT count(*) FROM cortexkit_owner", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0,
        "the snapshot must not carry the builder's owner into a test database"
    );
    assert_eq!(
        copy.query_row("SELECT COUNT(*) FROM machine_binding", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        copy.query_row("SELECT count(*) FROM board", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let fresh = AlfonsoCoreStore::open(&dev_descriptor(
        "template-standalone-fresh",
        root.path().join("fresh.db").to_string_lossy(),
    ))
    .unwrap();
    fresh
        .with_conn(|conn| {
            assert_eq!(schema(&copy), schema(conn));
            Ok(())
        })
        .unwrap();
    drop(copy);
    let reopened = AlfonsoCoreStore::open(&descriptor).unwrap();
    reopened
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM board", [], |r| r.get::<_, i64>(0))?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn only_test_stores_skip_flushes() {
    let root = ScratchDir::new("test-store-flushes");
    let synchronous = |store: &AlfonsoCoreStore| {
        let level = |connection: &Connection| {
            connection.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
        };
        store
            .with_conn(|writer| {
                let archive = crate::payload_archive::open_archive_for_test(writer)?;
                Ok((level(writer)?, level(&archive)?))
            })
            .unwrap()
    };
    let descriptor = |name: &str| {
        dev_descriptor(
            name,
            root.path().join(name).join("store.db").to_string_lossy(),
        )
    };
    // This process has opened no test store yet, so this is the released program's open.
    let released = AlfonsoCoreStore::open_cut_release(&descriptor("released")).unwrap();
    assert_eq!(
        synchronous(&released),
        (2, 2),
        "FULL for the store and its archive"
    );
    let throwaway = crate::open_migrated_for_tests(&descriptor("throwaway")).unwrap();
    assert_eq!(
        synchronous(&throwaway),
        (0, 0),
        "OFF for the store and its archive"
    );

    // Neither a locked nor a damaged file may fail earlier than without the hook.
    let locked = root.path().join("locked.db");
    let holder = Connection::open(&locked).unwrap();
    holder
        .execute_batch("CREATE TABLE t(a); BEGIN EXCLUSIVE")
        .unwrap();
    let damaged = root.path().join("damaged.db");
    std::fs::write(&damaged, "not a database ".repeat(100)).unwrap();
    for (path, code) in [
        (locked, rusqlite::ErrorCode::DatabaseBusy),
        (damaged, rusqlite::ErrorCode::NotADatabase),
    ] {
        let connection = Connection::open(path).expect("SQLite opens a file without reading it");
        connection.busy_timeout(std::time::Duration::ZERO).unwrap();
        let error = connection
            .query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
            .unwrap_err();
        assert_eq!(error.sqlite_error_code(), Some(code));
    }
}

#[test]
fn cut_release_template_does_not_copy_the_historical_schema() {
    let root = ScratchDir::new("template-cut-release");
    let historical = root.join("historical.db");
    let cut = root.join("cut.db");
    assert!(copy_migrated_template_for_tests(&dev_descriptor(
        "historical-template-copy",
        historical.to_string_lossy(),
    ))
    .unwrap());
    assert!(copy_test_template(
        &dev_descriptor("cut-template-copy", cut.to_string_lossy()),
        TestTemplateMode::CutRelease,
    )
    .unwrap());
    let fresh = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
        "fresh-cut",
        root.join("fresh.db").to_string_lossy(),
    ))
    .unwrap();
    let copied_schema = schema(&Connection::open(cut).unwrap());
    assert_ne!(
        copied_schema,
        schema(&Connection::open(historical).unwrap())
    );
    fresh
        .with_conn(|conn| {
            assert_eq!(copied_schema, schema(conn));
            Ok(())
        })
        .unwrap();
}

#[test]
fn template_copies_are_independent_and_existing_database_is_preserved() {
    let root = ScratchDir::new("template-isolation");
    let first = root.path().join("first.db");
    let second = root.path().join("nested/second.db");
    let first_descriptor = dev_descriptor("template-isolation-first", first.to_string_lossy());
    let second_descriptor = dev_descriptor("template-isolation-second", second.to_string_lossy());
    assert!(copy_migrated_template_for_tests(&first_descriptor).unwrap());
    assert!(copy_migrated_template_for_tests(&second_descriptor).unwrap());
    Connection::open(&first).unwrap().execute_batch(
        "CREATE TABLE fixture_marker(value TEXT); INSERT INTO fixture_marker VALUES('keep me');"
    ).unwrap();
    let before = std::fs::read(&first).unwrap();
    assert!(!copy_migrated_template_for_tests(&first_descriptor).unwrap());
    assert_eq!(std::fs::read(&first).unwrap(), before);
    assert_eq!(
        Connection::open(&second)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name='fixture_marker'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn production_copy_rehearsal_preserves_the_recorded_owner() {
    let root = ScratchDir::new("production-copy-owner");
    for owner in [prefrontal_core::MODULE_ID, "scratch-owner"] {
        let source = dev_descriptor(owner, root.join(format!("{owner}.db")).to_string_lossy());
        let writer = cortexkit_store::open_sqlite(&source).unwrap();
        let copy = root.join(format!("{owner}-copy.db"));
        writer
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [copy.to_string_lossy().as_ref()]))
            .unwrap();
        drop(writer);
        let open = crate::open_production_copy(copy.to_string_lossy(), |descriptor| {
            cortexkit_store::open_sqlite(descriptor).map_err(crate::CoreStoreError::backend)
        });
        if owner == prefrontal_core::MODULE_ID {
            assert!(open.is_ok());
        } else {
            let error = open.err().expect("a scratch-owned copy must be refused");
            assert!(error.message().contains("database ownership mismatch"));
            assert!(error.message().contains("take a fresh VACUUM INTO copy"));
            let original_owner = dev_descriptor(owner, copy.to_string_lossy());
            assert!(cortexkit_store::open_sqlite(&original_owner).is_ok());
        }
    }
}
