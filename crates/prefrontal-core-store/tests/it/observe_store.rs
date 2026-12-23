use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::Connection;

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

fn store(label: &str) -> (std::path::PathBuf, AlfonsoCoreStore) {
    let n = NEXT_DB.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root().join(format!(
        "alfonso-observe-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let descriptor = dev_descriptor(
        "alfonso-observe-test",
        dir.join("store.db").to_string_lossy().to_string(),
    );
    (
        dir,
        prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap(),
    )
}

#[test]
fn observe_runs_are_monotonic_pageable_and_kind_filtered() {
    let (dir, store) = store("ledger");
    for (kind, key, started) in [
        ("oneshot", "one", 10),
        ("gather", "two", 20),
        ("oneshot", "three", 30),
    ] {
        store
            .start_observe_run(kind, key, &format!("ses-{key}"), "/project", "p/m", started)
            .unwrap();
        store
            .finish_observe_run(kind, key, "ok", started + 1, r#"{"preview":"done"}"#)
            .unwrap();
    }

    let first_page = store.list_observe_runs(None, 2, None).unwrap();
    assert_eq!(
        first_page.iter().map(|row| row.ordinal).collect::<Vec<_>>(),
        vec![3, 2]
    );
    let second_page = store
        .list_observe_runs(Some(first_page[1].ordinal), 2, None)
        .unwrap();
    assert_eq!(second_page[0].ordinal, 1);
    let oneshots = store.list_observe_runs(None, 10, Some("oneshot")).unwrap();
    assert_eq!(
        oneshots
            .iter()
            .map(|row| row.run_key.as_str())
            .collect::<Vec<_>>(),
        vec!["three", "one"]
    );

    let db = dir.join("store.db");
    drop(store);
    Connection::open(db)
        .unwrap()
        .execute("DELETE FROM observe_runs WHERE ordinal=2", [])
        .unwrap();
    let descriptor = dev_descriptor(
        "alfonso-observe-test",
        dir.join("store.db").to_string_lossy().to_string(),
    );
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let ordinals = reopened
        .list_observe_runs(None, 10, None)
        .unwrap()
        .into_iter()
        .map(|row| row.ordinal)
        .collect::<Vec<_>>();
    assert_eq!(ordinals, vec![3, 1], "deleted rows leave observable gaps");
    drop(reopened);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn observe_schema_rejects_open_enum_values() {
    let (dir, store) = store("enums");
    assert!(store
        .start_observe_run("consult", "bad", "ses", "/project", "p/m", 1)
        .is_err());
    store
        .start_observe_run("oneshot", "good", "ses", "/project", "p/m", 1)
        .unwrap();
    assert!(store
        .finish_observe_run("oneshot", "good", "cancelled", 2, "{}")
        .is_err());
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}
