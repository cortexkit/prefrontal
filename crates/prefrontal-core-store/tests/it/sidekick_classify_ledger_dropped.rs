//! A fresh store omits the retired sidekick classifier ledger while keeping
//! background sidekick requests.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use rusqlite::Connection;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn store_path() -> (PathBuf, PathBuf) {
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root().join(format!(
        "sidekick-ledger-dropped-{nanos}-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("store.db");
    (dir, db)
}

fn open(db: &std::path::Path) {
    drop(
        open_migrated_for_tests(&dev_descriptor(
            "sidekick-ledger-dropped-test",
            db.to_string_lossy(),
        ))
        .unwrap(),
    );
}

fn has_table(db: &std::path::Path, name: &str) -> bool {
    Connection::open(db)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
            [name],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        == 1
}

#[test]
fn a_fresh_store_uses_awaited_work_instead_of_classifier_or_detached_ledgers() {
    let (dir, db) = store_path();
    open(&db);
    assert!(!has_table(&db, "sidekick_classify_decision"));
    assert!(!has_table(&db, "sidekick_detached_request"));
    assert!(has_table(&db, "awaited_work"));
    let _ = std::fs::remove_dir_all(dir);
}
